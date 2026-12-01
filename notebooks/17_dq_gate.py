# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))
from datetime import datetime, timezone
from shopstream.ops import ensure_ops_tables, log_run, raise_alert

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
ensure_ops_tables(spark, OPS)
S, G = SILVER, GOLD

COMPARE = {"==": lambda v, t: v == t, "<": lambda v, t: v < t, ">": lambda v, t: v > t}
CHECKS = [
    ("fact_pk_unique",
     f"SELECT count(*) - count(DISTINCT order_item_id) FROM {G}.fact_order_items", "==", 0, "block"),
    ("scd2_one_current_row",
     f"SELECT count(*) FROM (SELECT customer_id FROM {S}.customers_scd2 WHERE is_current "
     f"GROUP BY customer_id HAVING count(*) > 1)", "==", 0, "block"),
    ("scd2_no_overlaps",
     f"""SELECT count(*) FROM (SELECT customer_id, effective_to,
            lead(effective_from) OVER (PARTITION BY customer_id ORDER BY effective_from, _seq) nxt
          FROM {S}.customers_scd2) WHERE nxt IS NOT NULL AND (effective_to IS NULL OR effective_to > nxt)""",
     "==", 0, "block"),
    ("scd2_gaps_between_versions",
     f"""SELECT count(*) FROM (SELECT customer_id, effective_to,
            lead(effective_from) OVER (PARTITION BY customer_id ORDER BY effective_from, _seq) nxt
          FROM {S}.customers_scd2) WHERE nxt IS NOT NULL AND effective_to < nxt""", "==", 0, "warn"),
    ("fact_unknown_customer_pct",
     f"SELECT coalesce(100 * avg(CASE WHEN customer_sk = -1 THEN 1 ELSE 0 END), 0) FROM {G}.fact_order_items",
     "<", 1, "block"),
    ("revenue_not_negative",
     f"SELECT count(*) FROM {G}.agg_daily_sales WHERE revenue_usd < 0", "==", 0, "block"),
    ("orders_loaded_today",
     f"SELECT count(*) FROM {S}.orders WHERE to_date(order_ts) = current_date()", ">", 0, "warn"),
    ("azure_sql_tables_loaded_24h",
     f"""SELECT count(DISTINCT task) FROM {OPS}.pipeline_runs
          WHERE task LIKE 'azsql_%' AND status IN ('SUCCESS','SKIPPED')
            AND started_at > current_timestamp() - INTERVAL 24 HOURS""", ">", 3, "warn"),
    ("cdf_history_no_duplicates",
     f"""SELECT count(*) - count(DISTINCT order_id, commit_version, to_status)
          FROM {G}.order_status_history""", "==", 0, "block"),
    ("no_open_critical_alerts",
     f"""SELECT count(*) FROM {OPS}.alerts
          WHERE severity = 'critical' AND source IN ('freshness', 'anomaly', 'integrity') AND NOT acknowledged
            AND created_at > current_timestamp() - INTERVAL 2 HOURS""", "==", 0, "block"),
    ("suppliers_one_row_per_key",
     f"SELECT count(*) - count(DISTINCT supplier_id) FROM {S}.suppliers", "==", 0, "block"),
]

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.dq_gate_results (
  check_name STRING, value DOUBLE, rule STRING, passed BOOLEAN, severity STRING, checked_at TIMESTAMP)""")

failures, evidence = [], {}
started_at = datetime.now(timezone.utc)
m = {}
try:
    for name, sql, op, threshold, severity in CHECKS:
        value = float(spark.sql(sql).first()[0] or 0)
        passed = COMPARE[op](value, threshold)
        rule = f"{op} {threshold}"
        spark.sql(f"""INSERT INTO {OPS}.dq_gate_results VALUES
                     ('{name}', {value}, '{rule}', {passed}, '{severity}', current_timestamp())""")
        print(f"{'PASS' if passed else 'FAIL'}  {name}: value={value} rule {rule} [{severity}]")
        if not passed and sql.lstrip().startswith("SELECT count(*) FROM ("):
            rows_sql = sql.replace("SELECT count(*) FROM", "SELECT * FROM", 1)
            sample = [r.asDict() for r in spark.sql(f"SELECT * FROM ({rows_sql}) LIMIT 3").collect()]
            evidence[name] = sample
            print(f"   sample rows behind {name}: {sample}")
        if not passed and severity == "block":
            failures.append(name)
    m["details"] = {"failed_checks": failures}
    if failures:
        raise_alert(spark, OPS, "dq_gate", "critical", f"DQ gate blocked publishing: {failures}")
        raise Exception(f"DQ gate failed: {failures}  -> publishing tasks will not run. "
                        f"Evidence: { {k: v for k, v in evidence.items() if k in failures} }")
    log_run(spark, OPS, "gate", "dq_gate", "SUCCESS", started_at, batch_id=None,
            rows_in=m.get("rows_in"), rows_out=m.get("rows_out"), details=m.get("details"))
except Exception as e:
    log_run(spark, OPS, "gate", "dq_gate", "FAILED", started_at, batch_id=None, error=e)
    raise
