# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.dq import Rule, quarantine_bad_rows
from shopstream.ops import ensure_ops_tables, log_run, sql_with_retry

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("mode", "continuous", ["continuous", "available_now"])
dbutils.widgets.dropdown("weather_source", "eventhubs", ["eventhubs", "kafka"])
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, OPS = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.ops"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
MODE = dbutils.widgets.get("mode")
ensure_ops_tables(spark, OPS)

# COMMAND ----------

CLICK_SCHEMA = ("event_id STRING, session_id STRING, customer_id INT, event_type STRING, "
                "product_id INT, price DOUBLE, device STRING, event_ts TIMESTAMP")

CLICK_RULES = [
    Rule("event_id_not_null", "event_id IS NOT NULL"),
    Rule("event_ts_not_null", "event_ts IS NOT NULL"),
    Rule("valid_event_type", "event_type IN ('page_view','add_to_cart','checkout','purchase')"),
    Rule("event_ts_not_in_future", "event_ts <= current_timestamp() + INTERVAL 5 MINUTES"),
    Rule("price_positive", "price IS NULL OR price > 0"),
    Rule("customer_known", "customer_id IS NOT NULL", "warn"),
]

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.clickstream (
    event_id STRING, session_id STRING, customer_id INT, event_type STRING, product_id INT,
    price DOUBLE, device STRING, event_ts TIMESTAMP, event_date DATE,
    kafka_partition INT, kafka_offset BIGINT, _dq_warnings ARRAY<STRING>, _processed_at TIMESTAMP)
  CLUSTER BY (event_date, event_type)
  TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')""")

# COMMAND ----------

def process_clicks(batch_df, batch_id):
    started_at = datetime.now(timezone.utc)
    try:
        parsed = (batch_df
                  .select("value", "kafka_partition", "kafka_offset",
                          F.from_json("value", CLICK_SCHEMA).alias("j"))
                  .select("value", "kafka_partition", "kafka_offset", "j.*"))

        good = quarantine_bad_rows(spark, parsed, CLICK_RULES, OPS, "silver.clickstream", batch_id)

        clean = (good.drop("value")
                     .dropDuplicates(["event_id"])
                     .withColumn("event_date", F.to_date("event_ts"))
                     .withColumn("_processed_at", F.current_timestamp()))

        clean.createOrReplaceTempView("new_clicks")
        sql_with_retry(batch_df.sparkSession, f"""
            MERGE INTO {SILVER}.clickstream t
            USING new_clicks s
            ON t.event_id = s.event_id AND t.event_date >= current_date() - INTERVAL 3 DAYS
            WHEN NOT MATCHED THEN INSERT *""")
        log_run(spark, OPS, "silver", "clickstream", "SUCCESS", started_at,
                rows_in=batch_df.count(), batch_id=batch_id)
    except Exception as e:
        log_run(spark, OPS, "silver", "clickstream", "FAILED", started_at, batch_id=batch_id, error=e)
        raise

clicks_writer = (spark.readStream.table(f"{BRONZE}.kafka_clickstream")
                 .writeStream.foreachBatch(process_clicks)
                 .option("checkpointLocation", f"{CHECKPOINTS}/silver_clickstream")
                 .queryName("silver_clickstream"))
if MODE == "continuous":
    clicks_writer = clicks_writer.trigger(processingTime="1 minute")
else:
    clicks_writer = clicks_writer.trigger(availableNow=True)
clicks_writer.start()

# COMMAND ----------

WEATHER_SCHEMA = ("city STRING, observed_at STRING, temperature_c DOUBLE, humidity_pct DOUBLE, "
                  "precip_mm DOUBLE, wind_kmh DOUBLE, ingested_at TIMESTAMP")
WEATHER_RULES = [
    Rule("city_not_null", "city IS NOT NULL"),
    Rule("observed_at_valid", "observed_at IS NOT NULL"),
    Rule("temperature_realistic", "temperature_c BETWEEN -90 AND 60"),
    Rule("humidity_0_100", "humidity_pct BETWEEN 0 AND 100"),
    Rule("precip_not_negative", "precip_mm IS NULL OR precip_mm >= 0"),
]

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.weather (
    city STRING, observed_at TIMESTAMP, temperature_c DOUBLE, humidity_pct DOUBLE,
    precip_mm DOUBLE, wind_kmh DOUBLE, ingested_at TIMESTAMP, _dq_warnings ARRAY<STRING>)
  CLUSTER BY (city, observed_at)""")

def process_weather(batch_df, batch_id):
    started_at = datetime.now(timezone.utc)
    try:
        parsed = (batch_df.select("value", F.from_json("value", WEATHER_SCHEMA).alias("w"))
                          .select("value", "w.*")
                          .withColumn("observed_at", F.to_timestamp("observed_at")))
        good = quarantine_bad_rows(spark, parsed, WEATHER_RULES, OPS, "silver.weather", batch_id)
        good.drop("value").dropDuplicates(["city", "observed_at"]).createOrReplaceTempView("new_weather")
        batch_df.sparkSession.sql(f"""
            MERGE INTO {SILVER}.weather t USING new_weather s
            ON t.city = s.city AND t.observed_at = s.observed_at
            WHEN NOT MATCHED THEN INSERT *""")
        log_run(spark, OPS, "silver", "weather", "SUCCESS", started_at,
                rows_in=batch_df.count(), batch_id=batch_id)
    except Exception as e:
        log_run(spark, OPS, "silver", "weather", "FAILED", started_at, batch_id=batch_id, error=e)
        raise

WEATHER_BRONZE = "eh_weather" if dbutils.widgets.get("weather_source") == "eventhubs" else "kafka_weather"
weather_writer = (spark.readStream.table(f"{BRONZE}.{WEATHER_BRONZE}")
                  .writeStream.foreachBatch(process_weather)
                  .option("checkpointLocation", f"{CHECKPOINTS}/silver_weather_from_{WEATHER_BRONZE}")
                  .queryName("silver_weather"))
if MODE == "continuous":
    weather_writer = weather_writer.trigger(processingTime="1 minute")
else:
    weather_writer = weather_writer.trigger(availableNow=True)
weather_writer.start()

# COMMAND ----------

if MODE == "continuous":
    spark.streams.awaitAnyTermination()
else:
    for q in spark.streams.active:
        q.awaitTermination()
