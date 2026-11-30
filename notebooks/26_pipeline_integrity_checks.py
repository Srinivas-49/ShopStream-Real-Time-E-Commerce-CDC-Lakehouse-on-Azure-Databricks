# Databricks notebook source
import json
import os
import sys
from datetime import datetime, timezone

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run, raise_alert

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("days", "2")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, OPS = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.ops"
DAYS = int(dbutils.widgets.get("days"))
ensure_ops_tables(spark, OPS)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.integrity_results (
    checked_at TIMESTAMP, check_name STRING, object STRING, problem_count BIGINT, severity STRING, details STRING)""")
results = []

def record(check, obj, count, severity, details=None):
    results.append((datetime.now(timezone.utc), check, obj, int(count or 0), severity, json.dumps(details or {}, default=str)))
    print(f"{check:28} {obj:40} problems={count}")
    if count and severity in ("warning", "critical"):
        raise_alert(spark, OPS, "integrity", severity, f"{check}: {count} in {obj}", details,
                    dedup_key=f"integrity:{check}:{obj}")

# COMMAND ----------

started_at = datetime.now(timezone.utc)
for table in ["kafka_clickstream", "kafka_cdc", "kafka_weather", "kafka_clickstream_avro"]:
    if not spark.catalog.tableExists(f"{BRONZE}.{table}"):
        continue
    topic_col = "topic" if "topic" in spark.table(f"{BRONZE}.{table}").columns else "'clickstream_avro'"
    row = spark.sql(f"""
        WITH per_partition AS (
            SELECT {topic_col} AS topic, kafka_partition,
                   max(kafka_offset) - min(kafka_offset) + 1 AS expected,
                   count(DISTINCT kafka_offset)               AS distinct_seen,
                   count(*)                                   AS rows_seen
            FROM {BRONZE}.{table}
            WHERE _ingested_at >= current_timestamp() - INTERVAL {DAYS} DAYS
            GROUP BY 1, 2)
        SELECT coalesce(sum(expected - distinct_seen), 0) AS missing,
               coalesce(sum(rows_seen - distinct_seen), 0) AS repeated
        FROM per_partition""").first()
    record("offset_gaps", f"bronze.{table}", row.missing, "critical", {"days": DAYS})
    record("repeated_kafka_message", f"bronze.{table}", row.repeated, "critical")

# COMMAND ----------

if spark.catalog.tableExists(f"{BRONZE}.kafka_cdc"):
    redelivered = spark.sql(f"""
        SELECT count(*) - count(DISTINCT topic, key, get_json_object(value, '$.source.lsn'),
                                         get_json_object(value, '$.op')) AS n
        FROM {BRONZE}.kafka_cdc
        WHERE _ingested_at >= current_timestamp() - INTERVAL {DAYS} DAYS""").first().n
    record("debezium_redelivered_changes", "bronze.kafka_cdc", redelivered, "info")

# COMMAND ----------

UNIQUE_KEYS = [
    ("orders", "order_id", "true"),
    ("order_items", "order_item_id", "true"),
    ("clickstream", "event_id", "true"),
    ("customers_scd2", "customer_id", "is_current"),
    ("products_scd2", "product_id", "is_current"),
    ("reviews", "review_id", "true"),
    ("suppliers", "supplier_id", "true"),
    ("inventory_movements", "movement_id", "true"),
]
for table, key, condition in UNIQUE_KEYS:
    if spark.catalog.tableExists(f"{SILVER}.{table}"):
        dupes = spark.sql(f"SELECT count(*) - count(DISTINCT {key}) AS n FROM {SILVER}.{table} WHERE {condition}").first().n
        record("duplicate_keys", f"silver.{table}", dupes, "critical", {"key": key})

# COMMAND ----------

spark.createDataFrame(results, spark.table(f"{OPS}.integrity_results").schema) \
     .write.format("delta").mode("append").saveAsTable(f"{OPS}.integrity_results")
critical = [r for r in results if r[3] and r[4] == "critical"]
log_run(spark, OPS, "monitoring", "integrity_checks", "SUCCESS", started_at, rows_out=len(results),
        details={"critical_problems": [f"{r[1]}:{r[2]}" for r in critical]})
