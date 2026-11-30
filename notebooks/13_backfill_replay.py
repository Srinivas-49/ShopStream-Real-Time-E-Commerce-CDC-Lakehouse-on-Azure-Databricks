# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F
from datetime import datetime, timezone
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.dropdown("action", "rebuild_silver_clicks",
                         ["rebuild_silver_clicks", "reload_landing_files", "replay_kafka"])
dbutils.widgets.text("start_date", "2026-11-20")
dbutils.widgets.text("end_date", "2026-11-22")
dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
ensure_ops_tables(spark, OPS)
action, start, end = (dbutils.widgets.get(x) for x in ("action", "start_date", "end_date"))

# COMMAND ----------

if action == "rebuild_silver_clicks":
    started_at = datetime.now(timezone.utc)
    m = {}
    try:
        schema = spark.table(f"{SILVER}.clickstream").schema
        json_schema = "event_id STRING, session_id STRING, customer_id INT, event_type STRING, " \
                      "product_id INT, price DOUBLE, device STRING, event_ts TIMESTAMP"
        rebuilt = (spark.table(f"{BRONZE}.kafka_clickstream")
                   .select(F.from_json("value", json_schema).alias("j"), "kafka_partition", "kafka_offset")
                   .select("j.*", "kafka_partition", "kafka_offset")
                   .filter("event_id IS NOT NULL")
                   .withColumn("event_date", F.to_date("event_ts"))
                   .filter(f"event_date BETWEEN '{start}' AND '{end}'")
                   .dropDuplicates(["event_id"])
                   .withColumn("_dq_warnings", F.array().cast("array<string>"))
                   .withColumn("_processed_at", F.current_timestamp())
                   .select(*schema.fieldNames()))
        (rebuilt.write.mode("overwrite")
         .option("replaceWhere", f"event_date BETWEEN '{start}' AND '{end}'")
         .saveAsTable(f"{SILVER}.clickstream"))
        m["rows_out"] = rebuilt.count()
        log_run(spark, OPS, "backfill", f"silver_clicks_{start}_{end}", "SUCCESS", started_at, batch_id=None,
                rows_in=m.get("rows_in"), rows_out=m.get("rows_out"), details=m.get("details"))
    except Exception as e:
        log_run(spark, OPS, "backfill", f"silver_clicks_{start}_{end}", "FAILED", started_at, batch_id=None, error=e)
        raise

# COMMAND ----------

if action == "reload_landing_files":
    started_at = datetime.now(timezone.utc)
    m = {}
    try:
        q = (spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", "json")
             .option("cloudFiles.schemaLocation", f"{SCHEMAS}/reviews")
             .option("modifiedAfter", f"{start}T00:00:00Z")
             .option("modifiedBefore", f"{end}T23:59:59Z")
             .load(f"{LANDING}/reviews")
             .withColumn("_source_file", F.col("_metadata.file_path"))
             .withColumn("_ingested_at", F.current_timestamp())
             .writeStream
             .option("checkpointLocation", f"{CHECKPOINTS}/backfill_reviews_{start}_{end}")
             .option("mergeSchema", "true")
             .trigger(availableNow=True)
             .toTable(f"{BRONZE}.reviews"))
        q.awaitTermination()
        m["rows_in"] = q.lastProgress["numInputRows"] if q.lastProgress else 0
        log_run(spark, OPS, "backfill", f"reload_reviews_{start}_{end}", "SUCCESS", started_at, batch_id=None,
                rows_in=m.get("rows_in"), rows_out=m.get("rows_out"), details=m.get("details"))
    except Exception as e:
        log_run(spark, OPS, "backfill", f"reload_reviews_{start}_{end}", "FAILED", started_at, batch_id=None, error=e)
        raise

# COMMAND ----------

if action == "replay_kafka":
    start_ms = int(spark.sql(f"SELECT unix_millis(TIMESTAMP'{start} 00:00:00')").first()[0])
    end_ms = int(spark.sql(f"SELECT unix_millis(TIMESTAMP'{end} 23:59:59')").first()[0])
    started_at = datetime.now(timezone.utc)
    m = {}
    try:
        kafka_options = {"kafka.bootstrap.servers": dbutils.secrets.get("shopstream-kv", "kafka-bootstrap")}
        if "kafka-sasl-jaas" in [x.key for x in dbutils.secrets.list("shopstream-kv")]:
            kafka_options.update({"kafka.security.protocol": "SASL_SSL", "kafka.sasl.mechanism": "PLAIN",
                                  "kafka.sasl.jaas.config": dbutils.secrets.get("shopstream-kv", "kafka-sasl-jaas")})
        df = (spark.read.format("kafka").options(**kafka_options)
              .option("subscribe", "clickstream")
              .option("startingTimestamp", start_ms)
              .option("endingTimestamp", end_ms)
              .load())
        replay = df.select("topic", F.col("partition").alias("kafka_partition"),
                           F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_ts"),
                           F.col("key").cast("string"), F.col("value").cast("string"),
                           F.current_timestamp().alias("_ingested_at"), F.to_date("timestamp").alias("ingest_date"))
        replay.createOrReplaceTempView("replay")
        spark.sql(f"""MERGE INTO {BRONZE}.kafka_clickstream t USING replay s
                      ON t.topic = s.topic AND t.kafka_partition = s.kafka_partition
                         AND t.kafka_offset = s.kafka_offset AND t.ingest_date = s.ingest_date
                      WHEN NOT MATCHED THEN INSERT *""")
        m["rows_in"] = replay.count()
        log_run(spark, OPS, "backfill", f"replay_clickstream_{start}", "SUCCESS", started_at, batch_id=None,
                rows_in=m.get("rows_in"), rows_out=m.get("rows_out"), details=m.get("details"))
    except Exception as e:
        log_run(spark, OPS, "backfill", f"replay_clickstream_{start}", "FAILED", started_at, batch_id=None, error=e)
        raise
