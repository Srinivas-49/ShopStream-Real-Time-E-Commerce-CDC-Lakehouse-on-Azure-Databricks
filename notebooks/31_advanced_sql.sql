-- Databricks notebook source
USE CATALOG shopstream_dev;

-- COMMAND ----------

SELECT c.customer_id, f.order_id, f.order_ts, f.line_amount_usd,
       SUM(f.line_amount_usd) OVER (PARTITION BY c.customer_id ORDER BY f.order_ts, f.order_item_id
                                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
       ROUND(100 * f.line_amount_usd / SUM(f.line_amount_usd) OVER (PARTITION BY c.customer_id), 1) AS pct_of_customer
FROM gold.fact_order_items f
JOIN gold.dim_customer c ON c.customer_sk = f.customer_sk
ORDER BY c.customer_id, f.order_ts
LIMIT 50;

-- COMMAND ----------

WITH daily AS (
  SELECT date, CAST(date AS TIMESTAMP) AS day_ts, SUM(revenue_usd) AS revenue
  FROM gold.agg_daily_sales GROUP BY date)
SELECT date, revenue,
       AVG(revenue) OVER (ORDER BY day_ts RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW) AS avg_7d,
       revenue - LAG(revenue) OVER (ORDER BY date)                     AS change_vs_previous_day,
       ROUND(100 * (revenue / LAG(revenue, 7) OVER (ORDER BY date) - 1), 1) AS pct_vs_same_day_last_week
FROM daily ORDER BY date;

-- COMMAND ----------

WITH product_revenue AS (
  SELECT p.category, p.name, SUM(f.line_amount_usd) AS revenue
  FROM gold.fact_order_items f JOIN gold.dim_product p ON p.product_sk = f.product_sk
  GROUP BY ALL)
SELECT * FROM (
  SELECT category, name, revenue,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY revenue DESC) AS row_num,
         RANK()       OVER (PARTITION BY category ORDER BY revenue DESC) AS rnk,
         DENSE_RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS dense_rnk,
         NTILE(4)     OVER (ORDER BY revenue DESC)                       AS revenue_quartile
  FROM product_revenue)
WHERE row_num <= 3 ORDER BY category, row_num;

-- COMMAND ----------

SELECT DISTINCT customer_id,
       FIRST_VALUE(city) OVER w AS first_city,
       LAST_VALUE(city)  OVER w AS latest_city,
       COUNT(*)          OVER (PARTITION BY customer_id) AS versions
FROM silver.customers_scd2
WINDOW w AS (PARTITION BY customer_id ORDER BY effective_from
             ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
ORDER BY versions DESC LIMIT 20;

-- COMMAND ----------

WITH order_days AS (
  SELECT DISTINCT c.customer_id, to_date(f.order_ts) AS day
  FROM gold.fact_order_items f JOIN gold.dim_customer c ON c.customer_sk = f.customer_sk),
islands AS (
  SELECT customer_id, day,
         date_sub(day, CAST(ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY day) AS INT)) AS island_id
  FROM order_days)
SELECT customer_id, MIN(day) AS streak_start, MAX(day) AS streak_end, COUNT(*) AS days_in_a_row
FROM islands GROUP BY customer_id, island_id
ORDER BY days_in_a_row DESC LIMIT 10;

-- COMMAND ----------

WITH flagged AS (
  SELECT customer_id, event_ts, event_type,
         CASE WHEN LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts) IS NULL
                OR event_ts > LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts) + INTERVAL 30 MINUTES
              THEN 1 ELSE 0 END AS is_new_session
  FROM silver.clickstream WHERE customer_id IS NOT NULL AND event_date >= current_date() - 1),
numbered AS (
  SELECT *, SUM(is_new_session) OVER (PARTITION BY customer_id ORDER BY event_ts) AS session_no FROM flagged)
SELECT customer_id, session_no, MIN(event_ts) AS started, MAX(event_ts) AS ended, COUNT(*) AS clicks,
       MAX(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS converted
FROM numbered GROUP BY customer_id, session_no ORDER BY clicks DESC LIMIT 20;

-- COMMAND ----------

WITH RECURSIVE categories(category_id, parent_id, name) AS (
    SELECT * FROM VALUES (1, NULL, 'All'), (2, 1, 'Electronics'), (3, 2, 'Phones'), (4, 2, 'Laptops'),
                         (5, 1, 'Home'), (6, 5, 'Kitchen'), (7, 6, 'Coffee machines')),
tree AS (
    SELECT category_id, name, CAST(name AS STRING) AS path, 0 AS depth
    FROM categories WHERE parent_id IS NULL
    UNION ALL
    SELECT c.category_id, c.name, t.path || ' > ' || c.name, t.depth + 1
    FROM categories c JOIN tree t ON c.parent_id = t.category_id)
SELECT * FROM tree ORDER BY path;

-- COMMAND ----------

WITH RECURSIVE days(day) AS (
    SELECT DATE'2026-11-01'
    UNION ALL
    SELECT day + 1 FROM days WHERE day < DATE'2026-11-07')
SELECT d.day, coalesce(SUM(s.revenue_usd), 0) AS revenue
FROM days d LEFT JOIN gold.agg_daily_sales s ON s.date = d.day
GROUP BY d.day ORDER BY d.day;

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT p.category, SUM(f.line_amount_usd)
FROM gold.fact_order_items f JOIN gold.dim_product p ON p.product_sk = f.product_sk
WHERE f.date_key >= 20261101
GROUP BY p.category;

-- COMMAND ----------

ANALYZE TABLE gold.fact_order_items COMPUTE STATISTICS FOR ALL COLUMNS;
EXPLAIN COST SELECT COUNT(*) FROM gold.fact_order_items WHERE date_key >= 20261101;
