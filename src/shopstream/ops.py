import json
import random
import time
import uuid
from datetime import datetime, timezone


def ensure_ops_tables(spark, OPS):
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {OPS}.pipeline_runs (
        run_id STRING, pipeline STRING, task STRING, status STRING,
        started_at TIMESTAMP, ended_at TIMESTAMP, duration_s DOUBLE,
        rows_in BIGINT, rows_out BIGINT, rows_rejected BIGINT,
        batch_id BIGINT, error STRING, details STRING)
      USING DELTA CLUSTER BY (pipeline, started_at)""")
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {OPS}.watermarks (
        source STRING, watermark_value STRING, updated_at TIMESTAMP)
      USING DELTA""")
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {OPS}.alerts (
        alert_id STRING, created_at TIMESTAMP, source STRING, severity STRING,
        subject STRING, details STRING, acknowledged BOOLEAN, dedup_key STRING)
      USING DELTA CLUSTER BY (created_at)""")


def log_run(spark, OPS, pipeline, task, status, started_at,
            rows_in=None, rows_out=None, rows_rejected=None, batch_id=None, error=None, details=None):
    ended_at = datetime.now(timezone.utc)
    row = [(str(uuid.uuid4()), pipeline, task, status, started_at, ended_at,
            (ended_at - started_at).total_seconds(),
            rows_in, rows_out, rows_rejected, batch_id,
            str(error)[:4000] if error else None,
            json.dumps(details or {}, default=str))]
    (spark.createDataFrame(row, spark.table(f"{OPS}.pipeline_runs").schema)
          .write.format("delta").mode("append").saveAsTable(f"{OPS}.pipeline_runs"))


def raise_alert(spark, OPS, source, severity, subject, details=None, dedup_key=None):
    key = dedup_key or f"{source}:{subject}"
    already_open = spark.sql(f"""
        SELECT count(*) FROM {OPS}.alerts
        WHERE dedup_key = :key AND NOT acknowledged
          AND created_at > current_timestamp() - INTERVAL 24 HOURS""", args={"key": key}).first()[0]
    if already_open:
        print(f"(alert already open, not repeated) {subject}")
        return
    row = [(str(uuid.uuid4()), datetime.now(timezone.utc), source, severity, subject,
            json.dumps(details or {}, default=str), False, key)]
    (spark.createDataFrame(row, spark.table(f"{OPS}.alerts").schema)
          .write.format("delta").mode("append").saveAsTable(f"{OPS}.alerts"))
    print(f"ALERT [{severity}] {source}: {subject}")



def resolve_alerts(spark, OPS, dedup_key):
    spark.sql(f"""UPDATE {OPS}.alerts SET acknowledged = true
                  WHERE dedup_key = :key AND NOT acknowledged""", args={"key": dedup_key})


WRITE_CONFLICTS = (
    "ConcurrentAppendException", "ConcurrentDeleteReadException", "ConcurrentDeleteDeleteException",
    "ConcurrentTransactionException", "MetadataChangedException", "ProtocolChangedException",
    "DELTA_CONCURRENT_APPEND", "DELTA_CONCURRENT_DELETE_READ", "DELTA_CONCURRENT_DELETE_DELETE",
    "DELTA_CONCURRENT_TRANSACTION", "DELTA_METADATA_CHANGED", "DELTA_PROTOCOL_CHANGED",
)


def sql_with_retry(spark, sql, attempts=5):
    for attempt in range(1, attempts + 1):
        try:
            return spark.sql(sql)
        except Exception as e:
            is_conflict = any(name in f"{type(e).__name__} {e}" for name in WRITE_CONFLICTS)
            if not is_conflict or attempt == attempts:
                raise
            wait = min(60, 2 ** attempt) * random.uniform(0.5, 1.5)
            print(f"write conflict (attempt {attempt}/{attempts}), retry in {wait:.1f}s: {str(e)[:120]}")
            time.sleep(wait)
