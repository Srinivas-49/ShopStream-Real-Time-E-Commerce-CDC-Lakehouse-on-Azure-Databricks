# Databricks notebook source
from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("mode", "continuous", ["continuous", "available_now"])
dbutils.widgets.dropdown("include_weather", "false", ["false", "true"])
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE = f"{CATALOG}.bronze"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
SCOPE = "shopstream-kv"
MODE = dbutils.widgets.get("mode")

KAFKA_OPTIONS = {"kafka.bootstrap.servers": dbutils.secrets.get(SCOPE, "kafka-bootstrap")}
secret_names = [s.key for s in dbutils.secrets.list(SCOPE)]
if "kafka-sasl-jaas" in secret_names:
    KAFKA_OPTIONS.update({
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": dbutils.secrets.get(SCOPE, "kafka-sasl-jaas"),
    })

# COMMAND ----------

for table in ["kafka_clickstream", "kafka_weather", "kafka_cdc"]:
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {BRONZE}.{table} (
        topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP,
        key STRING, value STRING, _ingested_at TIMESTAMP, ingest_date DATE)
      CLUSTER BY (topic, ingest_date)
      TBLPROPERTIES ('delta.autoOptimize.optimizeWrite'='true',
                     'delta.autoOptimize.autoCompact'='true')""")

# COMMAND ----------

STREAMS = [
    ("clickstream",       False, "kafka_clickstream", 50000),
    (r"cdc\.public\..*",  True,  "kafka_cdc",         50000),
]
if dbutils.widgets.get("include_weather") == "true":
    STREAMS.append(("weather", False, "kafka_weather", 5000))

queries = []
for topics, is_pattern, table, max_offsets in STREAMS:
    raw = (spark.readStream.format("kafka")
           .options(**KAFKA_OPTIONS)
           .option("subscribePattern" if is_pattern else "subscribe", topics)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", max_offsets)
           .option("failOnDataLoss", "false")
           .option("kafka.request.timeout.ms", "60000")
           .option("minPartitions", "6")
           .load())

    bronze = raw.select(
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.current_timestamp().alias("_ingested_at"),
        F.to_date("timestamp").alias("ingest_date"),
    )

    writer = (bronze.writeStream
              .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{table}")
              .queryName(f"bronze_{table}"))
    if MODE == "continuous":
        writer = writer.trigger(processingTime="30 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    queries.append(writer.toTable(f"{BRONZE}.{table}"))

# COMMAND ----------

if MODE == "continuous":
    spark.streams.awaitAnyTermination()
else:
    for q in queries:
        q.awaitTermination()
