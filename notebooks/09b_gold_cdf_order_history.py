# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run, sql_with_retry

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("mode", "available_now", ["continuous", "available_now"])
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
SILVER, GOLD, OPS = f"{CATALOG}.silver", f"{CATALOG}.gold", f"{CATALOG}.ops"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
ensure_ops_tables(spark, OPS)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {GOLD}.order_status_history (
    order_id BIGINT, from_status STRING, to_status STRING, changed_at TIMESTAMP,
    commit_version BIGINT, change_type STRING, _loaded_at TIMESTAMP)
  CLUSTER BY (order_id)
  TBLPROPERTIES (delta.enableChangeDataFeed = true)""")

# COMMAND ----------

latest = spark.sql(f"DESCRIBE HISTORY {SILVER}.orders LIMIT 1").first()["version"]
first = max(latest - 5, 0)
display(spark.sql(f"""
    SELECT order_id, status, is_deleted, _change_type, _commit_version, _commit_timestamp
    FROM table_changes('{SILVER}.orders', {first}, {latest})
    ORDER BY _commit_version, order_id, _change_type"""))

# COMMAND ----------

def save_status_changes(changes_df, batch_id):
    started_at = datetime.now(timezone.utc)
    try:
        after = (changes_df
                 .filter(F.col("_change_type").isin("insert", "update_postimage"))
                 .select("order_id", "_commit_version", "_change_type", "_commit_timestamp",
                         F.when(F.col("is_deleted"), F.lit("DELETED")).otherwise(F.col("status")).alias("to_status"),
                         F.coalesce("updated_at", "_commit_timestamp").alias("changed_at")))

        before = (changes_df
                  .filter(F.col("_change_type") == "update_preimage")
                  .select("order_id", "_commit_version",
                          F.when(F.col("is_deleted"), F.lit("DELETED")).otherwise(F.col("status")).alias("from_status")))

        hard_deletes = (changes_df.filter(F.col("_change_type") == "delete")
                        .select("order_id", "_commit_version", "_change_type",
                                F.col("status").alias("from_status"), F.lit("DELETED").alias("to_status"),
                                F.col("_commit_timestamp").alias("changed_at")))

        transitions = (after.join(before, ["order_id", "_commit_version"], "left")
                       .filter(F.col("from_status").isNull() | (F.col("from_status") != F.col("to_status")))
                       .select("order_id", "from_status", "to_status", "changed_at",
                               F.col("_commit_version").alias("commit_version"),
                               F.col("_change_type").alias("change_type"))
                       .unionByName(hard_deletes.withColumnRenamed("_commit_version", "commit_version")
                                                .withColumnRenamed("_change_type", "change_type"))
                       .withColumn("_loaded_at", F.current_timestamp()))

        transitions.createOrReplaceTempView("new_transitions")
        sql_with_retry(changes_df.sparkSession, f"""
            MERGE INTO {GOLD}.order_status_history t
            USING new_transitions s
            ON t.order_id = s.order_id AND t.commit_version = s.commit_version AND t.to_status = s.to_status
            WHEN NOT MATCHED THEN INSERT *""")
        log_run(spark, OPS, "gold", "cdf_order_status_history", "SUCCESS", started_at,
                rows_in=changes_df.count(), batch_id=batch_id)
    except Exception as e:
        log_run(spark, OPS, "gold", "cdf_order_status_history", "FAILED", started_at, batch_id=batch_id, error=e)
        raise

cdf_stream = (spark.readStream
              .option("readChangeFeed", "true")
              .option("startingVersion", 0)
              .option("maxFilesPerTrigger", 500)
              .table(f"{SILVER}.orders"))

writer = (cdf_stream.writeStream
          .foreachBatch(save_status_changes)
          .option("checkpointLocation", f"{CHECKPOINTS}/gold_cdf_order_status_history")
          .queryName("gold_cdf_order_status_history"))
if dbutils.widgets.get("mode") == "continuous":
    writer = writer.trigger(processingTime="1 minute")
else:
    writer = writer.trigger(availableNow=True)
writer.start().awaitTermination()

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE VIEW {GOLD}.v_order_fulfillment AS
  SELECT order_id,
         max(CASE WHEN to_status = 'PLACED'    THEN changed_at END) AS placed_at,
         max(CASE WHEN to_status = 'PAID'      THEN changed_at END) AS paid_at,
         max(CASE WHEN to_status = 'SHIPPED'   THEN changed_at END) AS shipped_at,
         max(CASE WHEN to_status = 'DELIVERED' THEN changed_at END) AS delivered_at,
         round((unix_timestamp(max(CASE WHEN to_status = 'SHIPPED' THEN changed_at END)) -
                unix_timestamp(max(CASE WHEN to_status = 'PLACED'  THEN changed_at END))) / 3600, 2)
               AS hours_placed_to_shipped,
         max(CASE WHEN to_status = 'CANCELLED' THEN true ELSE false END) AS was_cancelled
  FROM {GOLD}.order_status_history
  GROUP BY order_id""")
display(spark.sql(f"SELECT * FROM {GOLD}.v_order_fulfillment ORDER BY placed_at DESC LIMIT 20"))
