# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, OPS = f"{CATALOG}.bronze", f"{CATALOG}.ops"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
ensure_ops_tables(spark, OPS)

SOURCES = [
    {"name": "reviews",         "format": "json",    "hints": "review_id BIGINT, rating INT, updated_at TIMESTAMP, created_at TIMESTAMP"},
    {"name": "fx_rates",        "format": "json",    "hints": "rate DOUBLE"},
    {"name": "product_catalog", "format": "csv",     "hints": "list_price DECIMAL(10,2)"},
    {"name": "adf_campaigns",   "format": "parquet", "hints": "campaign_id INT"},
]

# COMMAND ----------

failed = []
for src in SOURCES:
    name = src["name"]
    started_at = datetime.now(timezone.utc)
    try:
        reader = (spark.readStream.format("cloudFiles")
                  .option("cloudFiles.format", src["format"])
                  .option("cloudFiles.schemaLocation", f"{SCHEMAS}/{name}")
                  .option("cloudFiles.inferColumnTypes", "true")
                  .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                  .option("cloudFiles.schemaHints", src["hints"])
                  .option("cloudFiles.maxFilesPerTrigger", 1000)
                  .option("rescuedDataColumn", "_rescued_data"))
        if src["format"] == "csv":
            reader = reader.option("header", "true")

        df = (reader.load(f"{LANDING}/{name}")
              .withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_file_modified", F.col("_metadata.file_modification_time"))
              .withColumn("_ingested_at", F.current_timestamp()))

        query = (df.writeStream
                 .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{name}")
                 .option("mergeSchema", "true")
                 .trigger(availableNow=True)
                 .toTable(f"{BRONZE}.{name}"))
        query.awaitTermination()

        rows = int(query.lastProgress["numInputRows"]) if query.lastProgress else 0
        log_run(spark, OPS, "bronze", f"autoloader_{name}", "SUCCESS", started_at, rows_in=rows)
        print(f"{name}: {rows} new rows")
    except Exception as e:
        log_run(spark, OPS, "bronze", f"autoloader_{name}", "FAILED", started_at, error=e)
        failed.append(name)
        print(f"{name} FAILED: {str(e)[:300]}")

if failed:
    raise Exception(f"Auto Loader failed for {failed} -> task retry")
