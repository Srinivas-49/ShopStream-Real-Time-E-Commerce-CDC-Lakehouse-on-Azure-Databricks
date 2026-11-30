# Databricks notebook source
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("label", "baseline 1 worker")
dbutils.widgets.text("max_offsets_per_trigger", "50000")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, OPS = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.ops"
LABEL = dbutils.widgets.get("label")
ensure_ops_tables(spark, OPS)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.benchmarks (
    run_at TIMESTAMP, label STRING, rows BIGINT, batches INT, seconds DOUBLE,
    rows_per_second DOUBLE, batch_ms_p50 DOUBLE, batch_ms_p95 DOUBLE,
    e2e_latency_s_p50 DOUBLE, e2e_latency_s_p95 DOUBLE, e2e_latency_s_p99 DOUBLE, details STRING)""")

# COMMAND ----------

schema = ("event_id STRING, session_id STRING, customer_id INT, event_type STRING, product_id INT, "
          "price DOUBLE, device STRING, event_ts TIMESTAMP")
checkpoint = f"/Volumes/{CATALOG}/ops/checkpoints/benchmark_{datetime.now().strftime('%Y%m%d%H%M%S')}"

query = (spark.readStream
         .option("maxFilesPerTrigger", 100)
         .table(f"{BRONZE}.kafka_clickstream")
         .select(F.from_json("value", schema).alias("e")).select("e.*")
         .filter("event_id IS NOT NULL")
         .withColumn("event_date", F.to_date("event_ts"))
         .writeStream
         .option("checkpointLocation", checkpoint)
         .trigger(availableNow=True)
         .toTable(f"{OPS}._benchmark_clickstream"))
query.awaitTermination()

progress = [p for p in query.recentProgress if p["numInputRows"] > 0]
rows = sum(p["numInputRows"] for p in progress)
batch_ms = sorted(p["durationMs"]["triggerExecution"] for p in progress)
seconds = sum(batch_ms) / 1000
pick = lambda values, q: values[min(len(values) - 1, int(len(values) * q))] if values else None
print(f"{rows:,} rows in {len(progress)} batches, {seconds:.1f} s -> {rows / max(seconds, 0.001):,.0f} rows/s")
print(f"batch duration p50 {pick(batch_ms, .5)} ms, p95 {pick(batch_ms, .95)} ms")

# COMMAND ----------

lat = spark.sql(f"""
    SELECT percentile_approx(unix_timestamp(_processed_at) - unix_timestamp(event_ts), 0.50) AS p50,
           percentile_approx(unix_timestamp(_processed_at) - unix_timestamp(event_ts), 0.95) AS p95,
           percentile_approx(unix_timestamp(_processed_at) - unix_timestamp(event_ts), 0.99) AS p99
    FROM {SILVER}.clickstream
    WHERE event_date >= current_date() - 1 AND device = 'loadtest'""").first()
print(f"end-to-end latency (s): p50 {lat.p50}, p95 {lat.p95}, p99 {lat.p99}")

# COMMAND ----------

spark.createDataFrame([(datetime.now(timezone.utc), LABEL, int(rows), len(progress), float(seconds),
                        float(rows / max(seconds, 0.001)), float(pick(batch_ms, .5) or 0), float(pick(batch_ms, .95) or 0),
                        float(lat.p50 or 0), float(lat.p95 or 0), float(lat.p99 or 0),
                        json.dumps({"cluster": spark.conf.get("spark.databricks.clusterUsageTags.clusterName", "?"),
                                    "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions")}))],
                      spark.table(f"{OPS}.benchmarks").schema) \
     .write.format("delta").mode("append").saveAsTable(f"{OPS}.benchmarks")
spark.sql(f"DROP TABLE IF EXISTS {OPS}._benchmark_clickstream")
display(spark.sql(f"SELECT * FROM {OPS}.benchmarks ORDER BY run_at DESC"))
