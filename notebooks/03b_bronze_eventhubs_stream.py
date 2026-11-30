# Databricks notebook source
import json

from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("mode", "continuous", ["continuous", "available_now"])
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
CHECKPOINT = f"/Volumes/{CATALOG}/ops/checkpoints/bronze_eh_weather"
TARGET = f"{CATALOG}.bronze.eh_weather"

# COMMAND ----------

connection_string = dbutils.secrets.get("shopstream-kv", "eh-weather-listen")

starting_position = {"offset": "-1", "seqNo": -1, "enqueuedTime": None, "isInclusive": True}

eh_conf = {
    "eventhubs.connectionString":
        sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connection_string),
    "eventhubs.consumerGroup": "databricks",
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
