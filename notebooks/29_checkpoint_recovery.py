# Databricks notebook source
import json

from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("checkpoint_name", "bronze_kafka_clickstream")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE = f"{CATALOG}.bronze"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
SCOPE = "shopstream-kv"

# COMMAND ----------

checkpoint = f"{CHECKPOINTS}/{dbutils.widgets.get('checkpoint_name')}"
offset_files = sorted(dbutils.fs.ls(f"{checkpoint}/offsets"), key=lambda f: int(f.name) if f.name.isdigit() else -1)
commit_files = sorted(dbutils.fs.ls(f"{checkpoint}/commits"), key=lambda f: int(f.name) if f.name.isdigit() else -1)
last_planned = offset_files[-1].name
last_committed = commit_files[-1].name if commit_files else "none"
print(f"last planned batch: {last_planned}, last committed batch: {last_committed}")

lines = dbutils.fs.head(offset_files[-1].path, 100000).splitlines()
print("Kafka offsets planned for that batch:", lines[-1])

# COMMAND ----------

def starting_offsets_from_bronze(bronze_table, topic, partitions):
    seen = {row.kafka_partition: row.next_offset for row in spark.sql(f"""
        SELECT kafka_partition, max(kafka_offset) + 1 AS next_offset
        FROM {bronze_table} WHERE topic = '{topic}' GROUP BY kafka_partition""").collect()}
    return json.dumps({topic: {str(p): int(seen.get(p, -2)) for p in range(partitions)}})

start_json = starting_offsets_from_bronze(f"{BRONZE}.kafka_clickstream", "clickstream", partitions=6)
print("restart from:", start_json)

KAFKA_OPTIONS = {"kafka.bootstrap.servers": dbutils.secrets.get(SCOPE, "kafka-bootstrap")}
if "kafka-sasl-jaas" in [s.key for s in dbutils.secrets.list(SCOPE)]:
    KAFKA_OPTIONS.update({"kafka.security.protocol": "SASL_SSL", "kafka.sasl.mechanism": "PLAIN",
                          "kafka.sasl.jaas.config": dbutils.secrets.get(SCOPE, "kafka-sasl-jaas")})

recovered = (spark.readStream.format("kafka").options(**KAFKA_OPTIONS)
             .option("subscribe", "clickstream")
             .option("startingOffsets", start_json)
             .option("failOnDataLoss", "false")
             .load()
             .select("topic", F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                     F.col("timestamp").alias("kafka_ts"), F.col("key").cast("string").alias("key"),
                     F.col("value").cast("string").alias("value"), F.current_timestamp().alias("_ingested_at"),
                     F.to_date("timestamp").alias("ingest_date")))

# COMMAND ----------

last_good = spark.sql(f"SELECT max(kafka_ts) FROM {BRONZE}.kafka_clickstream").first()[0]
start_ms = int(last_good.timestamp() * 1000) - 10 * 60 * 1000 if last_good else 0
by_time = (spark.readStream.format("kafka").options(**KAFKA_OPTIONS)
           .option("subscribe", "clickstream")
           .option("startingTimestamp", str(start_ms))
           .load())
print("would restart from", last_good, "minus 10 minutes")

# COMMAND ----------

last_silver = spark.sql(f"SELECT max(_processed_at) FROM {CATALOG}.silver.clickstream").first()[0]
print("Silver last processed at:", last_silver)
bronze_from_time = (spark.readStream
                    .option("startingTimestamp", str(last_silver))
                    .table(f"{BRONZE}.kafka_clickstream"))

# COMMAND ----------

last_file = spark.sql(f"SELECT max(_file_modified) FROM {BRONZE}.reviews").first()[0]
print("restart Auto Loader with modifiedAfter =", last_file)
