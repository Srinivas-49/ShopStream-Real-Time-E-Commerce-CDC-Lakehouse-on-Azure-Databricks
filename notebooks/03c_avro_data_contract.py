# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

sys.path.append(os.path.abspath("../src"))
from shopstream.dq import Rule, quarantine_bad_rows
from shopstream.ops import ensure_ops_tables, log_run, sql_with_retry

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("mode", "available_now", ["continuous", "available_now"])
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, OPS = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.ops"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
SCOPE = "shopstream-kv"
ensure_ops_tables(spark, OPS)

with open(os.path.abspath("../contracts/clickstream_event.avsc")) as f:
    CONTRACT = f.read()

KAFKA_OPTIONS = {"kafka.bootstrap.servers": dbutils.secrets.get(SCOPE, "kafka-bootstrap")}
if "kafka-sasl-jaas" in [s.key for s in dbutils.secrets.list(SCOPE)]:
    KAFKA_OPTIONS.update({"kafka.security.protocol": "SASL_SSL", "kafka.sasl.mechanism": "PLAIN",
                          "kafka.sasl.jaas.config": dbutils.secrets.get(SCOPE, "kafka-sasl-jaas")})

# COMMAND ----------

raw = (spark.readStream.format("kafka").options(**KAFKA_OPTIONS)
       .option("subscribe", "clickstream_avro")
       .option("startingOffsets", "earliest")
       .option("includeHeaders", "true")
       .option("maxOffsetsPerTrigger", 50000)
       .load())

bronze = raw.select(
    F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_ts"), F.col("key").cast("string").alias("key"),
    F.col("value"),
    F.expr("cast(filter(headers, h -> h.key = 'schema-id')[0].value as string)").alias("schema_id"),
    F.expr("cast(filter(headers, h -> h.key = 'schema-version')[0].value as string)").alias("schema_version"),
    F.current_timestamp().alias("_ingested_at"))

w = (bronze.writeStream.option("checkpointLocation", f"{CHECKPOINTS}/bronze_clickstream_avro")
     .queryName("bronze_clickstream_avro"))
w = w.trigger(processingTime="30 seconds") if dbutils.widgets.get("mode") == "continuous" else w.trigger(availableNow=True)
bronze_query = w.toTable(f"{BRONZE}.kafka_clickstream_avro")

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.clickstream_contract (
    event_id STRING, session_id STRING, customer_id INT, event_type STRING, product_id INT,
    price DOUBLE, device STRING, event_ts TIMESTAMP, campaign_id INT, schema_version STRING,
    kafka_partition INT, kafka_offset BIGINT, _dq_warnings ARRAY<STRING>, _processed_at TIMESTAMP)
  CLUSTER BY (event_ts)""")

RULES = [
    Rule("decoded_with_contract", "event_id IS NOT NULL"),
    Rule("known_schema_version", "schema_version IN ('1', '2')"),
    Rule("price_positive", "price IS NULL OR price > 0"),
]

def to_silver(batch_df, batch_id):
    started_at = datetime.now(timezone.utc)
    try:
        decoded = (batch_df
                   .select("kafka_partition", "kafka_offset", "schema_version",
                           F.base64("value").alias("raw_base64"),
                           from_avro("value", CONTRACT, {"mode": "PERMISSIVE"}).alias("e"))
                   .select("kafka_partition", "kafka_offset", "schema_version", "raw_base64", "e.*"))
        good = quarantine_bad_rows(spark, decoded, RULES, OPS, "silver.clickstream_contract", batch_id)
        good.drop("raw_base64").dropDuplicates(["event_id"]) \
            .withColumn("_processed_at", F.current_timestamp()).createOrReplaceTempView("new_events")
        sql_with_retry(batch_df.sparkSession, f"""
            MERGE INTO {SILVER}.clickstream_contract t USING new_events s
            ON t.event_id = s.event_id
            WHEN NOT MATCHED THEN INSERT *""")
        log_run(spark, OPS, "silver", "clickstream_contract", "SUCCESS", started_at,
                rows_in=batch_df.count(), batch_id=batch_id)
    except Exception as e:
        log_run(spark, OPS, "silver", "clickstream_contract", "FAILED", started_at, batch_id=batch_id, error=e)
        raise

if dbutils.widgets.get("mode") == "available_now":
    bronze_query.awaitTermination()
w2 = (spark.readStream.table(f"{BRONZE}.kafka_clickstream_avro").writeStream.foreachBatch(to_silver)
      .option("checkpointLocation", f"{CHECKPOINTS}/silver_clickstream_contract").queryName("silver_clickstream_contract"))
w2 = w2.trigger(processingTime="1 minute") if dbutils.widgets.get("mode") == "continuous" else w2.trigger(availableNow=True)
w2.start().awaitTermination()
