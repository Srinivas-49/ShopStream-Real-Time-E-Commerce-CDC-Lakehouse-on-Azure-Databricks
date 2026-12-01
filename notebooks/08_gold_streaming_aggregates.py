# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F

dbutils.widgets.dropdown("mode", "continuous", ["continuous", "available_now"])
dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"

spark.conf.set("spark.sql.streaming.stateStore.providerClass",
               "com.databricks.sql.streaming.state.RocksDBStateStoreProvider")
spark.conf.set("spark.sql.shuffle.partitions", "64")

def start(df, name, mode="append"):
    w = (df.writeStream.outputMode(mode)
         .option("checkpointLocation", f"{CHECKPOINTS}/gold_{name}")
         .queryName(f"gold_{name}"))
    w = w.trigger(processingTime="1 minute") if dbutils.widgets.get("mode") == "continuous" \
        else w.trigger(availableNow=True)
    return w.toTable(f"{GOLD}.{name}")

clicks = spark.readStream.option("skipChangeCommits", "true").table(f"{SILVER}.clickstream")

# COMMAND ----------

clicks_5min = (clicks
    .withWatermark("event_ts", "10 minutes")
    .groupBy(F.window("event_ts", "5 minutes"), "event_type", "device")
    .agg(F.count("*").alias("events"),
         F.approx_count_distinct("session_id").alias("sessions"),
         F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))).alias("revenue"))
    .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
            "event_type", "device", "events", "sessions", F.coalesce("revenue", F.lit(0.0)).alias("revenue")))
q1 = start(clicks_5min, "clicks_5min")

# COMMAND ----------

weather = spark.readStream.table(f"{SILVER}.weather")
weather_sliding = (weather
    .withWatermark("observed_at", "1 hour")
    .groupBy(F.window("observed_at", "1 hour", "15 minutes"), "city")
    .agg(F.avg("temperature_c").alias("avg_temp_c"), F.max("precip_mm").alias("max_precip_mm"),
         F.count("*").alias("readings"))
    .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
            "city", F.round("avg_temp_c", 2).alias("avg_temp_c"), "max_precip_mm", "readings"))
q2 = start(weather_sliding, "weather_hourly_sliding")

# COMMAND ----------

sessions = (clicks
    .withWatermark("event_ts", "30 minutes")
    .groupBy(F.session_window("event_ts", "30 minutes"), "session_id", "customer_id")
    .agg(F.count("*").alias("events"),
         F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("converted"),
         F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))).alias("session_revenue"))
    .select("session_id", "customer_id",
            F.col("session_window.start").alias("session_start"),
            F.col("session_window.end").alias("session_end"),
            ((F.unix_timestamp("session_window.end") - F.unix_timestamp("session_window.start")) / 60)
              .alias("duration_min"),
            "events", F.col("converted").cast("boolean").alias("converted"), "session_revenue"))
q3 = start(sessions, "user_sessions")

# COMMAND ----------

if dbutils.widgets.get("mode") == "continuous":
    spark.streams.awaitAnyTermination()
else:
    for q in (q1, q2, q3):
        q.awaitTermination()
