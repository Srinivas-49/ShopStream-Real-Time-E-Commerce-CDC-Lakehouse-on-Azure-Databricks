# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))
from datetime import datetime, timezone
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
ensure_ops_tables(spark, OPS)

TABLES = [f"{BRONZE}.kafka_clickstream", f"{BRONZE}.kafka_cdc", f"{SILVER}.clickstream",
          f"{SILVER}.orders", f"{SILVER}.order_items", f"{SILVER}.customers_scd2",
          f"{SILVER}.products_scd2", f"{GOLD}.fact_order_items", f"{GOLD}.agg_daily_sales"]

# COMMAND ----------

for t in TABLES:
    started_at = datetime.now(timezone.utc)
    m = {}
    try:
        r = spark.sql(f"OPTIMIZE {t}").first()
        spark.sql(f"VACUUM {t}")
        spark.sql(f"ANALYZE TABLE {t} COMPUTE STATISTICS FOR ALL COLUMNS")
        m["details"] = {"optimize_metrics": str(r["metrics"])[:1000] if r else None}
        log_run(spark, OPS, "maintenance", f"optimize_{t.split('.')[-1]}", "SUCCESS", started_at, batch_id=None,
                rows_in=m.get("rows_in"), rows_out=m.get("rows_out"), details=m.get("details"))
    except Exception as e:
        log_run(spark, OPS, "maintenance", f"optimize_{t.split('.')[-1]}", "FAILED", started_at, batch_id=None, error=e)
        raise
