# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))

from datetime import datetime, timezone
from shopstream.ops import ensure_ops_tables, log_run, sql_with_retry

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
ensure_ops_tables(spark, OPS)
S, G = SILVER, GOLD

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {G}.dim_date AS
  SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS date,
         year(d) AS year, quarter(d) AS quarter, month(d) AS month,
         date_format(d, 'MMMM') AS month_name, weekofyear(d) AS week,
         dayofweek(d) AS day_of_week, dayofweek(d) IN (1, 7) AS is_weekend
  FROM (SELECT explode(sequence(DATE'2020-01-01', DATE'2030-12-31', INTERVAL 1 DAY)) AS d)""")

spark.sql(f"""CREATE OR REPLACE VIEW {G}.dim_customer AS
  SELECT customer_sk, customer_id, first_name, last_name, email, phone, city, country, segment,
         CASE WHEN effective_from = min(effective_from) OVER (PARTITION BY customer_id)
              THEN TIMESTAMP'1900-01-01' ELSE effective_from END AS effective_from,
         coalesce(effective_to, TIMESTAMP'9999-12-31') AS effective_to, is_current
  FROM {S}.customers_scd2
  UNION ALL
  SELECT -1, -1, 'Unknown', 'Unknown', NULL, NULL, 'Unknown', 'Unknown', 'Unknown',
         TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31', true""")

spark.sql(f"""CREATE OR REPLACE VIEW {G}.dim_product AS
  SELECT product_sk, product_id, sku, name, category, price AS list_price, currency, is_active,
         CASE WHEN effective_from = min(effective_from) OVER (PARTITION BY product_id)
              THEN TIMESTAMP'1900-01-01' ELSE effective_from END AS effective_from,
         coalesce(effective_to, TIMESTAMP'9999-12-31') AS effective_to, is_current
  FROM {S}.products_scd2
  UNION ALL
  SELECT -1, -1, 'UNKNOWN', 'Unknown', 'Unknown', NULL, NULL, NULL,
         TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31', true""")

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {G}.fact_order_items (
  order_item_id BIGINT, order_id BIGINT, date_key INT, customer_sk BIGINT, product_sk BIGINT,
  order_ts TIMESTAMP, status STRING, currency STRING, quantity INT,
  unit_price DECIMAL(10,2), line_amount DECIMAL(12,2), line_amount_usd DECIMAL(12,2),
  _updated_at TIMESTAMP)
  CLUSTER BY (date_key, customer_sk)""")

# COMMAND ----------

started_at = datetime.now(timezone.utc)
try:
    bookmarks = {r.source: int(r.watermark_value) for r in spark.sql(
        f"SELECT source, watermark_value FROM {OPS}.watermarks WHERE source LIKE 'cdf_silver_%'").collect()}
    last_orders = bookmarks.get("cdf_silver_orders", -1)
    last_items = bookmarks.get("cdf_silver_order_items", -1)
    now_orders = spark.sql(f"DESCRIBE HISTORY {S}.orders LIMIT 1").first()["version"]
    now_items = spark.sql(f"DESCRIBE HISTORY {S}.order_items LIMIT 1").first()["version"]

    parts = ["SELECT CAST(NULL AS BIGINT) AS order_id WHERE false"]
    if now_orders > last_orders:
        parts.append(f"SELECT order_id FROM table_changes('{S}.orders', {last_orders + 1}, {now_orders})")
    if now_items > last_items:
        parts.append(f"SELECT order_id FROM table_changes('{S}.order_items', {last_items + 1}, {now_items})")
    (spark.sql(" UNION ".join(parts))
          .write.format("delta").mode("overwrite").saveAsTable(f"{OPS}._changed_orders"))
    spark.table(f"{OPS}._changed_orders").createOrReplaceTempView("changed_orders")

    spark.sql(f"""CREATE OR REPLACE TEMP VIEW new_fact_rows AS
      SELECT /*+ BROADCAST(fx), BROADCAST(fx_latest) */ i.order_item_id, o.order_id,
             CAST(date_format(o.order_ts, 'yyyyMMdd') AS INT)       AS date_key,
             coalesce(c.customer_sk, -1)                             AS customer_sk,
             coalesce(p.product_sk, -1)                              AS product_sk,
             o.order_ts, o.status, o.currency, i.quantity, i.unit_price,
             CAST(i.quantity * i.unit_price AS DECIMAL(12,2))        AS line_amount,
             CAST(i.quantity * i.unit_price / coalesce(fx.usd_rate, fx_latest.usd_rate, 1)
                  AS DECIMAL(12,2))                                  AS line_amount_usd,
             (o.is_deleted OR i.is_deleted)                          AS is_deleted
      FROM changed_orders ch
      JOIN {S}.orders o       ON o.order_id = ch.order_id
      JOIN {S}.order_items i  ON i.order_id = o.order_id
      LEFT JOIN {G}.dim_customer c ON c.customer_id = o.customer_id
            AND o.order_ts >= c.effective_from AND o.order_ts < c.effective_to
      LEFT JOIN {G}.dim_product p  ON p.product_id = i.product_id
            AND o.order_ts >= p.effective_from AND o.order_ts < p.effective_to
      LEFT JOIN {S}.fx_rates fx ON fx.currency = o.currency AND fx.rate_date = to_date(o.order_ts)
      LEFT JOIN (SELECT currency, max_by(usd_rate, rate_date) AS usd_rate
                 FROM {S}.fx_rates GROUP BY currency) fx_latest ON fx_latest.currency = o.currency""")

    sql_with_retry(spark, f"""
      MERGE INTO {G}.fact_order_items t
      USING new_fact_rows s ON t.order_item_id = s.order_item_id
      WHEN MATCHED AND s.is_deleted THEN DELETE
      WHEN MATCHED THEN UPDATE SET
          t.status = s.status, t.customer_sk = s.customer_sk, t.product_sk = s.product_sk,
          t.quantity = s.quantity, t.unit_price = s.unit_price, t.line_amount = s.line_amount,
          t.line_amount_usd = s.line_amount_usd, t._updated_at = current_timestamp()
      WHEN NOT MATCHED AND NOT s.is_deleted THEN INSERT
          (order_item_id, order_id, date_key, customer_sk, product_sk, order_ts, status, currency,
           quantity, unit_price, line_amount, line_amount_usd, _updated_at)
          VALUES (s.order_item_id, s.order_id, s.date_key, s.customer_sk, s.product_sk, s.order_ts,
           s.status, s.currency, s.quantity, s.unit_price, s.line_amount, s.line_amount_usd,
           current_timestamp())""")

    spark.sql(f"""
        MERGE INTO {OPS}.watermarks t
        USING (SELECT 'cdf_silver_orders' AS source, '{now_orders}' AS watermark_value
               UNION ALL
               SELECT 'cdf_silver_order_items', '{now_items}') s
        ON t.source = s.source
        WHEN MATCHED THEN UPDATE SET t.watermark_value = s.watermark_value, t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (source, watermark_value, updated_at)
                              VALUES (s.source, s.watermark_value, current_timestamp())""")
    log_run(spark, OPS, "gold", "fact_order_items", "SUCCESS", started_at,
            rows_out=spark.table("new_fact_rows").count(),
            details={"orders_versions": [last_orders + 1, now_orders], "items_versions": [last_items + 1, now_items]})
except Exception as e:
    log_run(spark, OPS, "gold", "fact_order_items", "FAILED", started_at, error=e)
    raise

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {G}.agg_daily_sales (
  date DATE, category STRING, country STRING, segment STRING, orders BIGINT, units BIGINT,
  revenue_usd DECIMAL(22,2), avg_order_value_usd DECIMAL(38,6)) CLUSTER BY (date)""")
spark.sql(f"""INSERT OVERWRITE {G}.agg_daily_sales
  SELECT d.date, p.category, c.country, c.segment,
         count(DISTINCT f.order_id)            AS orders,
         sum(f.quantity)                       AS units,
         sum(f.line_amount_usd)                AS revenue_usd,
         sum(f.line_amount_usd) / count(DISTINCT f.order_id) AS avg_order_value_usd
  FROM {G}.fact_order_items f
  JOIN {G}.dim_date d      ON d.date_key = f.date_key
  JOIN {G}.dim_product p   ON p.product_sk = f.product_sk
  JOIN {G}.dim_customer c  ON c.customer_sk = f.customer_sk
  WHERE f.status <> 'CANCELLED'
  GROUP BY ALL""")

recon = spark.sql(f"""
  SELECT count(*)                                                     AS fact_rows,
         count_if(f.status = 'CANCELLED')                             AS cancelled,
         count_if(f.status IS NULL)                                   AS status_null,
         count_if(d.date_key IS NULL)                                 AS no_date_match,
         count_if(p.product_sk IS NULL)                               AS no_product_match,
         count_if(c.customer_sk IS NULL)                              AS no_customer_match,
         min(f.date_key) AS min_date_key, max(f.date_key) AS max_date_key
  FROM {G}.fact_order_items f
  LEFT JOIN {G}.dim_date d     ON d.date_key = f.date_key
  LEFT JOIN {G}.dim_product p  ON p.product_sk = f.product_sk
  LEFT JOIN {G}.dim_customer c ON c.customer_sk = f.customer_sk""").first().asDict()
recon["agg_rows"] = spark.table(f"{G}.agg_daily_sales").count()
print("agg_daily_sales reconciliation:", recon)
log_run(spark, OPS, "gold", "agg_daily_sales", "SUCCESS" if recon["agg_rows"] > 0 or recon["fact_rows"] == 0 else "FAILED",
        datetime.now(timezone.utc), rows_in=recon["fact_rows"], rows_out=recon["agg_rows"], details=recon)

# COMMAND ----------

if spark.catalog.tableExists(f"{S}.stores"):
    spark.sql(f"""CREATE OR REPLACE VIEW {G}.dim_store AS
      SELECT store_id, store_code, city, country, manager, is_open
      FROM {S}.stores WHERE NOT _is_deleted""")

if spark.catalog.tableExists(f"{S}.suppliers"):
    spark.sql(f"""CREATE OR REPLACE VIEW {G}.dim_supplier AS
      SELECT supplier_id, name, country, rating FROM {S}.suppliers WHERE NOT _is_deleted""")

if spark.catalog.tableExists(f"{S}.inventory_movements"):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {G}.fact_inventory_daily (
      date_key INT, store_id INT, product_sk BIGINT, units_in BIGINT, units_out BIGINT,
      net_change BIGINT, movements BIGINT) CLUSTER BY (date_key, store_id)""")
    (spark.sql(f"""
        SELECT CAST(date_format(m.moved_at, 'yyyyMMdd') AS INT)        AS date_key,
               m.store_id,
               coalesce(p.product_sk, -1)                               AS product_sk,
               sum(CASE WHEN m.qty_change > 0 THEN m.qty_change ELSE 0 END)  AS units_in,
               sum(CASE WHEN m.qty_change < 0 THEN -m.qty_change ELSE 0 END) AS units_out,
               sum(m.qty_change)                                        AS net_change,
               count(*)                                                 AS movements
        FROM {S}.inventory_movements m
        LEFT JOIN {G}.dim_product p ON p.product_id = m.product_id
             AND m.moved_at >= p.effective_from AND m.moved_at < p.effective_to
        WHERE m.moved_at >= current_date() - INTERVAL 7 DAYS AND NOT m._is_deleted
        GROUP BY ALL""")
     .write.format("delta").mode("overwrite")
     .option("replaceWhere", "date_key >= CAST(date_format(current_date() - INTERVAL 7 DAYS, 'yyyyMMdd') AS INT)")
     .saveAsTable(f"{G}.fact_inventory_daily"))
