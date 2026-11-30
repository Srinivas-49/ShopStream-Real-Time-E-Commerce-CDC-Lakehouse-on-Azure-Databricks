# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.cdc import merge_scd1, merge_scd2, parse_debezium
from shopstream.cdc_tables import TABLES
from shopstream.dq import quarantine_bad_rows
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("mode", "available_now", ["continuous", "available_now"])
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, OPS = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.ops"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
ensure_ops_tables(spark, OPS)

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.orders (
  order_id BIGINT NOT NULL, customer_id INT, status STRING, currency STRING,
  order_ts TIMESTAMP, updated_at TIMESTAMP, is_deleted BOOLEAN, _seq BIGINT, _updated_at TIMESTAMP)
  CLUSTER BY (order_id) TBLPROPERTIES (delta.enableChangeDataFeed = true)""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.order_items (
  order_item_id BIGINT NOT NULL, order_id BIGINT, product_id INT, quantity INT,
  unit_price DECIMAL(10,2), updated_at TIMESTAMP, is_deleted BOOLEAN, _seq BIGINT, _updated_at TIMESTAMP)
  CLUSTER BY (order_id) TBLPROPERTIES (delta.enableChangeDataFeed = true)""")

existing = {r["key"] for r in spark.sql(f"SHOW TBLPROPERTIES {SILVER}.order_items").collect()}
if "delta.constraints.qty_positive" not in existing:
    spark.sql(f"ALTER TABLE {SILVER}.order_items ADD CONSTRAINT qty_positive CHECK (quantity > 0)")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.customers_scd2 (
  customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  customer_id INT NOT NULL, first_name STRING, last_name STRING, email STRING, phone STRING,
  city STRING, country STRING, segment STRING,
  _hash STRING, effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN, _seq BIGINT)
  CLUSTER BY (customer_id, is_current) TBLPROPERTIES (delta.enableChangeDataFeed = true)""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.products_scd2 (
  product_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  product_id INT NOT NULL, sku STRING, name STRING, category STRING, price DECIMAL(10,2),
  currency STRING, is_active BOOLEAN,
  _hash STRING, effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN, _seq BIGINT)
  CLUSTER BY (product_id, is_current) TBLPROPERTIES (delta.enableChangeDataFeed = true)""")

# COMMAND ----------

def apply_cdc(batch_df, batch_id):
    batch_df = batch_df.persist()

    for name, t in TABLES.items():
        started_at = datetime.now(timezone.utc)
        part = batch_df.filter(F.col("topic") == f"cdc.public.{name}")
        if part.isEmpty():
            continue
        try:
            changes = parse_debezium(part, t["columns"])

            for column, data_type in t["cast"].items():
                changes = changes.withColumn(column, F.col(column).cast(data_type))

            changes = quarantine_bad_rows(spark, changes, t["rules"], OPS, f"silver.cdc_{name}", batch_id)

            if t["mode"] == "scd1":
                other_columns = [c for c in t["columns"] if c != t["key"]]
                merge_scd1(spark, changes, f"{SILVER}.{name}", [t["key"]], other_columns)
            else:
                merge_scd2(spark, changes, f"{SILVER}.{name}_scd2", [t["key"]], t["tracked"])

            log_run(spark, OPS, "silver", f"cdc_{name}", "SUCCESS", started_at,
                    rows_in=changes.count(), batch_id=batch_id)
        except Exception as e:
            log_run(spark, OPS, "silver", f"cdc_{name}", "FAILED", started_at, batch_id=batch_id, error=e)
            raise

    batch_df.unpersist()

# COMMAND ----------

writer = (spark.readStream.table(f"{BRONZE}.kafka_cdc")
          .writeStream.foreachBatch(apply_cdc)
          .option("checkpointLocation", f"{CHECKPOINTS}/silver_cdc")
          .queryName("silver_cdc"))
if dbutils.widgets.get("mode") == "continuous":
    writer = writer.trigger(processingTime="1 minute")
else:
    writer = writer.trigger(availableNow=True)
writer.start().awaitTermination()
