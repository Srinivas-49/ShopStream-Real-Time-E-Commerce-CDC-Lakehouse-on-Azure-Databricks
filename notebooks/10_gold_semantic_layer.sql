-- Databricks notebook source
USE CATALOG shopstream_dev;

-- COMMAND ----------

ALTER TABLE silver.customers_scd2 ALTER COLUMN email DROP MASK;
ALTER TABLE silver.customers_scd2 ALTER COLUMN phone DROP MASK;
ALTER TABLE gold.agg_daily_sales DROP ROW FILTER;

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.v_sales AS
SELECT
  f.order_id                AS `Order ID`,
  d.date                    AS `Order Date`,
  d.month_name              AS `Month`,
  c.country                 AS `Country`,
  c.city                    AS `City at Order Time`,
  c.segment                 AS `Customer Segment`,
  p.category                AS `Product Category`,
  p.name                    AS `Product`,
  f.status                  AS `Order Status`,
  f.quantity                AS `Units`,
  f.line_amount_usd         AS `Revenue USD`
FROM gold.fact_order_items f
JOIN gold.dim_date d     ON d.date_key = f.date_key
JOIN gold.dim_customer c ON c.customer_sk = f.customer_sk
JOIN gold.dim_product p  ON p.product_sk = f.product_sk
WHERE f.status <> 'CANCELLED';

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.mv_sales_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 0.1
source: shopstream_dev.gold.fact_order_items
joins:
  - name: product
    source: shopstream_dev.gold.dim_product
    on: source.product_sk = product.product_sk
  - name: customer
    source: shopstream_dev.gold.dim_customer
    on: source.customer_sk = customer.customer_sk
filter: status <> 'CANCELLED'
dimensions:
  - name: Order Month
    expr: DATE_TRUNC('MONTH', order_ts)
  - name: Category
    expr: product.category
  - name: Country
    expr: customer.country
measures:
  - name: Revenue
    expr: SUM(line_amount_usd)
  - name: Orders
    expr: COUNT(DISTINCT order_id)
  - name: Average Order Value
    expr: SUM(line_amount_usd) / COUNT(DISTINCT order_id)
$$;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION gold.mask_email(email STRING)
RETURN CASE WHEN is_account_group_member('pii-readers') THEN email
            ELSE concat('***@', split_part(email, '@', 2)) END;

CREATE OR REPLACE FUNCTION gold.mask_phone(phone STRING)
RETURN CASE WHEN is_account_group_member('pii-readers') THEN phone ELSE '***-****' END;


CREATE OR REPLACE VIEW gold.v_customers_secure AS
SELECT customer_sk, customer_id, first_name, last_name,
       gold.mask_email(email) AS email, gold.mask_phone(phone) AS phone,
       city, country, segment, effective_from, effective_to, is_current
FROM gold.dim_customer;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION gold.country_filter(country STRING)
RETURN is_account_group_member('global-analysts')
    OR (country = 'IN' AND is_account_group_member('analysts-india'))
    OR (country = 'US' AND is_account_group_member('analysts-us'));

CREATE OR REPLACE VIEW gold.v_daily_sales_secure AS
SELECT * FROM gold.agg_daily_sales WHERE gold.country_filter(country);

-- COMMAND ----------

ALTER TABLE silver.customers_scd2 SET TAGS ('domain' = 'customer', 'contains_pii' = 'true');
ALTER TABLE silver.customers_scd2 ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE gold.fact_order_items SET TAGS ('domain' = 'sales', 'tier' = 'gold');
COMMENT ON TABLE gold.fact_order_items IS 'Grain: one row per order line. Amounts in order currency and USD.';
ALTER TABLE gold.fact_order_items ALTER COLUMN line_amount_usd COMMENT 'quantity * unit_price converted with FX rate of order date';
ALTER TABLE gold.fact_order_items SET OWNER TO `data-engineers`;

-- COMMAND ----------

SELECT source_table_full_name, target_table_full_name, entity_type, event_time
FROM system.access.table_lineage
WHERE target_table_full_name LIKE 'shopstream_dev.gold.%'
ORDER BY event_time DESC LIMIT 50;

-- COMMAND ----------

ALTER TABLE gold.fact_order_items ALTER COLUMN order_item_id SET NOT NULL;
ALTER TABLE gold.fact_order_items DROP CONSTRAINT IF EXISTS pk_fact_order_items;
ALTER TABLE gold.fact_order_items ADD CONSTRAINT pk_fact_order_items PRIMARY KEY (order_item_id);