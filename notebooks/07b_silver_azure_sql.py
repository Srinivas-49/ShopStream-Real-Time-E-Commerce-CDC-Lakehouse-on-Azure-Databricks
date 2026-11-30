# Databricks notebook source
import json
import os
import sys

from pyspark.sql import Window, functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.dq import Rule, quarantine_bad_rows
from shopstream.ops import sql_with_retry

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, OPS = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.ops"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"

with open(os.path.abspath("../config/azure_sql_sources.json")) as f:
    SOURCES = json.load(f)["sources"]

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

SEQUENCE_COLUMN = {
    "timestamp":       lambda src: F.unix_micros(F.col(src["watermark_column"])),
    "rowversion":      lambda src: F.col("_rowversion"),
    "identity":        lambda src: F.col(src["watermark_column"]).cast("long"),
    "change_tracking": lambda src: F.col("_ct_version"),
}
TECH_COLUMNS = ["_ct_operation", "_ct_version", "_rowversion", "_source_table",
                "_watermark_from", "_watermark_to", "_run_id", "_dq_warnings"]

# COMMAND ----------

def upsert_to_silver(batch_df, batch_id, src):
    name, key = src["table"].split(".")[1], src["primary_key"]
    silver_table = f"{SILVER}.{name}"

    rules = [Rule(rule_name, condition) for rule_name, condition in src["dq_rules"]]
    good = quarantine_bad_rows(spark, batch_df, rules, OPS, f"silver.{name}", batch_id)

    good = good.withColumn("_sequence", SEQUENCE_COLUMN[src["watermark_type"]](src))
    newest_first = Window.partitionBy(key).orderBy(F.col("_sequence").desc(), F.col("_extracted_at").desc())
    latest = (good.withColumn("_rn", F.row_number().over(newest_first))
                  .filter("_rn = 1")
                  .drop("_rn", *[c for c in TECH_COLUMNS if c in good.columns])
                  .withColumn("_updated_at", F.current_timestamp()))

    if not spark.catalog.tableExists(silver_table):
        latest.limit(0).write.format("delta").option("delta.enableChangeDataFeed", "true") \
              .saveAsTable(silver_table)
        spark.sql(f"ALTER TABLE {silver_table} CLUSTER BY ({key})")

    latest.createOrReplaceTempView("incoming")
    sql_with_retry(batch_df.sparkSession, f"""
        MERGE INTO {silver_table} t
        USING incoming s
        ON t.{key} = s.{key}
        WHEN MATCHED AND s._sequence > t._sequence AND s._is_deleted THEN UPDATE SET
             t._is_deleted = true, t._sequence = s._sequence, t._updated_at = s._updated_at
        WHEN MATCHED AND s._sequence > t._sequence THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    print(f"{silver_table}: batch {batch_id} merged")

# COMMAND ----------

for src in SOURCES:
    name = src["table"].split(".")[1]
    if not spark.catalog.tableExists(f"{BRONZE}.azsql_{name}"):
        print(f"skip {name}: Bronze table does not exist yet (run notebook 04 first)")
        continue
    (spark.readStream.table(f"{BRONZE}.azsql_{name}")
          .writeStream
          .foreachBatch(lambda df, batch_id, src=src: upsert_to_silver(df, batch_id, src))
          .option("checkpointLocation", f"{CHECKPOINTS}/silver_azsql_{name}")
          .trigger(availableNow=True)
          .start()
          .awaitTermination())
