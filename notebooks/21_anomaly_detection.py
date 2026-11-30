# Databricks notebook source
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run, raise_alert

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("evaluate_day", "")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
OPS = f"{CATALOG}.ops"
ensure_ops_tables(spark, OPS)

with open(os.path.abspath("../config/data_slas.json")) as f:
    config = json.load(f)
SETTINGS, METRICS = config["anomaly_settings"], config["anomaly_metrics"]

target_day = dbutils.widgets.get("evaluate_day") or str(date.today() - timedelta(days=1))
first_day = str(date.fromisoformat(target_day) - timedelta(days=SETTINGS["history_days"]))

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.metric_history (
    metric STRING, day DATE, value DOUBLE, computed_at TIMESTAMP) CLUSTER BY (metric, day)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.anomaly_results (
    metric STRING, day DATE, value DOUBLE, mean DOUBLE, stddev DOUBLE, history_days BIGINT,
    z_score DOUBLE, pct_change DOUBLE, status STRING, checked_at TIMESTAMP) CLUSTER BY (day)""")

# COMMAND ----------

started_at = datetime.now(timezone.utc)
for metric in METRICS:
    sql = metric["sql"].format(catalog=CATALOG)
    try:
        daily = spark.sql(f"SELECT day, CAST(value AS DOUBLE) AS value FROM ({sql}) "
                          f"WHERE day BETWEEN '{first_day}' AND '{target_day}'")
    except Exception as e:
        print(f"skip {metric['name']}: {str(e)[:120]}")
        continue
    daily.createOrReplaceTempView("daily")
    spark.sql(f"""
        MERGE INTO {OPS}.metric_history t
        USING (SELECT '{metric['name']}' AS metric, day, value FROM daily) s
        ON t.metric = s.metric AND t.day = s.day
        WHEN MATCHED THEN UPDATE SET t.value = s.value, t.computed_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (metric, day, value, computed_at)
                              VALUES (s.metric, s.day, s.value, current_timestamp())""")

# COMMAND ----------

verdicts = spark.sql(f"""
    WITH history AS (
        SELECT metric, avg(value) AS mean, stddev_samp(value) AS stddev, count(*) AS history_days
        FROM {OPS}.metric_history
        WHERE day >= DATE'{first_day}' AND day < DATE'{target_day}'
        GROUP BY metric),
    target AS (
        SELECT metric, value FROM {OPS}.metric_history WHERE day = DATE'{target_day}'),
    scored AS (
        SELECT h.metric,
               DATE'{target_day}'          AS day,
               coalesce(t.value, 0)        AS value,
               h.mean, h.stddev, h.history_days,
               CASE WHEN h.stddev > 0 THEN (coalesce(t.value, 0) - h.mean) / h.stddev
                    WHEN coalesce(t.value, 0) = h.mean THEN 0
                    ELSE 99 END             AS z_score,
               CASE WHEN h.mean <> 0 THEN 100 * (coalesce(t.value, 0) - h.mean) / h.mean END AS pct_change
        FROM history h LEFT JOIN target t ON t.metric = h.metric)
    SELECT *,
           CASE WHEN history_days < {SETTINGS['min_history_days']} THEN 'NOT_ENOUGH_HISTORY'
                WHEN abs(z_score) >= {SETTINGS['z_critical']}    THEN 'CRITICAL'
                WHEN abs(z_score) >= {SETTINGS['z_warning']}     THEN 'WARNING'
                ELSE 'OK' END AS status,
           current_timestamp() AS checked_at
    FROM scored""")
verdicts.createOrReplaceTempView("verdicts")

spark.sql(f"""
    MERGE INTO {OPS}.anomaly_results t USING verdicts s
    ON t.metric = s.metric AND t.day = s.day
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *""")

rows = verdicts.collect()
for r in rows:
    print(f"{r.status:18} {r.metric:28} value={r.value:.1f} mean={r.mean or 0:.1f} z={r.z_score or 0:.2f}")
    if r.status in ("WARNING", "CRITICAL"):
        direction = "higher" if (r.value or 0) > (r.mean or 0) else "lower"
        raise_alert(spark, OPS, "anomaly", r.status.lower(),
                    f"{r.metric} on {target_day} is {abs(r.pct_change or 0):.0f}% {direction} than usual "
                    f"(z = {r.z_score:.1f})",
                    {"metric": r.metric, "value": r.value, "mean": r.mean, "z": r.z_score},
                    dedup_key=f"anomaly:{r.metric}:{target_day}")

log_run(spark, OPS, "monitoring", "anomaly_detection", "SUCCESS", started_at, rows_out=len(rows),
        details={"day": target_day, "anomalies": [r.metric for r in rows if r.status in ("WARNING", "CRITICAL")]})
