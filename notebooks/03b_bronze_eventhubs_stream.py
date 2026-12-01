# Databricks notebook source
import json

from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("mode", "continuous", ["continuous", "available_now"])
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
CHECKPOINT = f"/Volumes/{CATALOG}/ops/checkpoints/bronze_eh_weather"
TARGET = f"{CATALOG}.bronze.eh_weather"

# COMMAND ----------

dbutils.widgets.text("eventhub_name", "weather")
dbutils.widgets.text("consumer_group", "$Default")
import re

SCOPE = "shopstream-kv"


def connection_string_for(hub):
    """Hub-level listen string if Key Vault has a full one; otherwise derive it from the
    namespace connection string inside the Kafka JAAS secret. Values are never printed."""
    candidates = []
    if "eh-weather-listen" in [s.key for s in dbutils.secrets.list(SCOPE)]:
        candidates.append(("eh-weather-listen", dbutils.secrets.get(SCOPE, "eh-weather-listen")))
    jaas = dbutils.secrets.get(SCOPE, "kafka-sasl-jaas")
    match = re.search(r'password="([^"]+)"', jaas)
    if match:
        candidates.append(("kafka-sasl-jaas", match.group(1)))
    for source, raw in candidates:
        value = raw.strip().strip('"').rstrip(";")
        parts = dict(p.split("=", 1) for p in value.split(";") if "=" in p)
        if {"Endpoint", "SharedAccessKeyName", "SharedAccessKey"} <= parts.keys():
            parts.setdefault("EntityPath", hub)
            print(f"Event Hubs connection string from secret '{source}' (keys: {sorted(parts)})")
            return ";".join(f"{k}={v}" for k, v in parts.items())
        print(f"secret '{source}' is not a full connection string (keys found: {sorted(parts)})")
    raise ValueError("No usable Event Hubs connection string in Key Vault")


connection_string = connection_string_for(dbutils.widgets.get("eventhub_name"))

starting_position = {"offset": "-1", "seqNo": -1, "enqueuedTime": None, "isInclusive": True}

eh_conf = {
    "eventhubs.connectionString":
        sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connection_string),
    "eventhubs.consumerGroup": dbutils.widgets.get("consumer_group"),
    "eventhubs.startingPosition": json.dumps(starting_position),
    "maxEventsPerTrigger": 5000,
    "eventhubs.operationTimeout": "PT60S",
}

# COMMAND ----------

raw = spark.readStream.format("eventhubs").options(**eh_conf).load()

bronze = raw.select(
    F.lit("weather").alias("topic"),
    F.col("partition").cast("int").alias("kafka_partition"),
    F.col("sequenceNumber").alias("kafka_offset"),
    F.col("enqueuedTime").alias("kafka_ts"),
    F.col("partitionKey").alias("key"),
    F.col("body").cast("string").alias("value"),
    F.col("properties").cast("string").alias("eh_properties"),
    F.current_timestamp().alias("_ingested_at"),
    F.to_date("enqueuedTime").alias("ingest_date"),
)

writer = (bronze.writeStream
          .option("checkpointLocation", CHECKPOINT)
          .option("mergeSchema", "true")
          .queryName("bronze_eh_weather"))
if dbutils.widgets.get("mode") == "continuous":
    writer = writer.trigger(processingTime="30 seconds")
else:
    writer = writer.trigger(availableNow=True)

query = writer.toTable(TARGET)
query.awaitTermination()
