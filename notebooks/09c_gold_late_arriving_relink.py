# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run, raise_alert, sql_with_retry

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("max_unknown_hours", "6")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
SILVER, GOLD, OPS = f"{CATALOG}.silver", f"{CATALOG}.gold", f"{CATALOG}.ops"
MAX_UNKNOWN_HOURS = int(dbutils.widgets.get("max_unknown_hours"))
ensure_ops_tables(spark, OPS)

# COMMAND ----------

started_at = datetime.now(timezone.utc)
try:
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW relinked AS
      SELECT f.order_item_id,
             CASE WHEN f.customer_sk = -1 THEN coalesce(c.customer_sk, -1) ELSE f.customer_sk END AS customer_sk,
             CASE WHEN f.product_sk  = -1 THEN coalesce(p.product_sk,  -1) ELSE f.product_sk  END AS product_sk
      FROM {GOLD}.fact_order_items f
      JOIN {SILVER}.orders o       ON o.order_id = f.order_id
      JOIN {SILVER}.order_items i  ON i.order_item_id = f.order_item_id
      LEFT JOIN {GOLD}.dim_customer c ON c.customer_id = o.customer_id AND c.customer_sk <> -1
            AND f.order_ts >= c.effective_from AND f.order_ts < c.effective_to
      LEFT JOIN {GOLD}.dim_product p  ON p.product_id = i.product_id AND p.product_sk <> -1
            AND f.order_ts >= p.effective_from AND f.order_ts < p.effective_to
      WHERE f.customer_sk = -1 OR f.product_sk = -1""")

    waiting = spark.sql("SELECT count(*) FROM relinked").first()[0]
    fixable = spark.sql("SELECT count(*) FROM relinked WHERE customer_sk <> -1 OR product_sk <> -1").first()[0]

    sql_with_retry(spark, f"""
        MERGE INTO {GOLD}.fact_order_items t
        USING (SELECT * FROM relinked WHERE customer_sk <> -1 OR product_sk <> -1) s
        ON t.order_item_id = s.order_item_id
        WHEN MATCHED THEN UPDATE SET
             t.customer_sk = s.customer_sk, t.product_sk = s.product_sk, t._updated_at = current_timestamp()""")

    still = spark.sql(f"""
        SELECT count(*) AS n,
               max((unix_timestamp(current_timestamp()) - unix_timestamp(_updated_at)) / 3600) AS oldest_hours
        FROM {GOLD}.fact_order_items WHERE customer_sk = -1 OR product_sk = -1""").first()
    print(f"unknown facts before: {waiting}, re-linked now: {fixable}, still unknown: {still.n}")
    if still.n and (still.oldest_hours or 0) > MAX_UNKNOWN_HOURS:
        raise_alert(spark, OPS, "late_arriving", "warning",
                    f"{still.n} fact rows still have an unknown customer/product after "
                    f"{still.oldest_hours:.0f} h - check the dimension source",
                    {"still_unknown": still.n}, dedup_key="late_arriving:fact_order_items")
    log_run(spark, OPS, "gold", "late_arriving_relink", "SUCCESS", started_at, rows_out=fixable,
            details={"unknown_before": waiting, "still_unknown": still.n})
except Exception as e:
    log_run(spark, OPS, "gold", "late_arriving_relink", "FAILED", started_at, error=e)
    raise
