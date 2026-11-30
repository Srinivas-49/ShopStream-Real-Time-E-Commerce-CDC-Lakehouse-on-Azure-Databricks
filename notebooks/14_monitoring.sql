-- Databricks notebook source
USE CATALOG shopstream_dev;

-- COMMAND ----------

SELECT pipeline, task, started_at, error
FROM ops.pipeline_runs
WHERE status = 'FAILED' AND started_at > current_timestamp() - INTERVAL 24 HOURS
ORDER BY started_at DESC;

-- COMMAND ----------

SELECT 'silver.clickstream' AS table_name,
       timestampdiff(MINUTE, max(_processed_at), current_timestamp()) AS minutes_stale
FROM silver.clickstream
UNION ALL
SELECT 'silver.orders', timestampdiff(MINUTE, max(_updated_at), current_timestamp()) FROM silver.orders
UNION ALL
SELECT 'gold.clicks_5min', timestampdiff(MINUTE, max(window_end), current_timestamp()) FROM gold.clicks_5min;

-- COMMAND ----------

SELECT date_trunc('HOUR', checked_at) AS hour, table_name, rule,
       sum(failed_rows) AS failed, sum(total_rows) AS total,
       round(100 * sum(failed_rows) / nullif(sum(total_rows), 0), 2) AS pct_failed
FROM ops.dq_results
WHERE checked_at > current_timestamp() - INTERVAL 7 DAYS
GROUP BY ALL ORDER BY hour DESC;

-- COMMAND ----------

SELECT source, count(*) AS quarantined_rows
FROM ops.quarantine
WHERE quarantined_at > current_timestamp() - INTERVAL 1 HOUR AND NOT reprocessed
GROUP BY source ORDER BY quarantined_rows DESC;

-- COMMAND ----------

WITH daily AS (
  SELECT event_date, count(*) AS n FROM silver.clickstream
  WHERE event_date > current_date() - 8 GROUP BY event_date)
SELECT (SELECT n FROM daily WHERE event_date = current_date()) /
       (SELECT avg(n) FROM daily WHERE event_date < current_date()) AS ratio_vs_7d_avg;

-- COMMAND ----------

SELECT j.name AS job_name, r.run_id, r.result_state, r.period_start_time, r.period_end_time,
       timestampdiff(SECOND, r.period_start_time, r.period_end_time) AS duration_s
FROM system.lakeflow.job_run_timeline r
JOIN system.lakeflow.jobs j USING (workspace_id, job_id)
WHERE r.period_start_time > current_timestamp() - INTERVAL 7 DAYS
  AND j.name LIKE 'shopstream%'
ORDER BY r.period_start_time DESC;

-- COMMAND ----------

SELECT u.usage_date, u.usage_metadata.job_id, u.sku_name,
       sum(u.usage_quantity) AS dbus,
       sum(u.usage_quantity * p.pricing.default) AS est_cost_usd
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date > current_date() - 30 AND u.custom_tags['project'] = 'shopstream'
GROUP BY ALL ORDER BY usage_date DESC, est_cost_usd DESC;

-- COMMAND ----------

SELECT topic, kafka_partition, max(kafka_offset) AS last_offset,
       timestampdiff(SECOND, max(kafka_ts), current_timestamp()) AS seconds_behind
FROM bronze.kafka_clickstream WHERE ingest_date >= current_date() - 1
GROUP BY ALL;

-- COMMAND ----------

SELECT event_time, user_identity.email, action_name, request_params.full_name_arg AS object
FROM system.access.audit
WHERE service_name = 'unityCatalog' AND request_params.full_name_arg LIKE '%customers_scd2%'
  AND event_time > current_timestamp() - INTERVAL 7 DAYS
ORDER BY event_time DESC;

-- COMMAND ----------

SELECT statement_text, executed_by, total_duration_ms, read_bytes, produced_rows
FROM system.query.history
WHERE start_time > current_timestamp() - INTERVAL 1 DAY
ORDER BY total_duration_ms DESC LIMIT 20;

-- COMMAND ----------

SELECT count_if(severity = 'critical') AS open_critical,
       count_if(severity = 'warning')  AS open_warning,
       max(created_at)                 AS latest_alert
FROM ops.alerts
WHERE NOT acknowledged AND created_at > current_timestamp() - INTERVAL 24 HOURS;

-- COMMAND ----------

SELECT created_at, severity, source, subject
FROM ops.alerts WHERE NOT acknowledged ORDER BY created_at DESC LIMIT 50;

-- COMMAND ----------

SELECT table_name, status, round(minutes_old) AS minutes_old, max_minutes, severity, checked_at
FROM ops.freshness_results
QUALIFY row_number() OVER (PARTITION BY table_name ORDER BY checked_at DESC) = 1
ORDER BY status DESC, minutes_old DESC;

-- COMMAND ----------

SELECT day, metric, round(value, 1) AS value, round(mean, 1) AS usual, round(z_score, 2) AS z, status
FROM ops.anomaly_results WHERE day > current_date() - 14 ORDER BY day DESC, abs(z_score) DESC;

-- COMMAND ----------

SELECT table_name, max(backed_up_at) AS last_backup,
       timestampdiff(HOUR, max(backed_up_at), current_timestamp()) AS hours_since_backup
FROM ops.backup_runs WHERE status = 'SUCCESS' GROUP BY table_name ORDER BY hours_since_backup DESC;

-- COMMAND ----------

SELECT round(sum(u.usage_quantity * p.pricing.default), 2)                 AS est_cost_usd_today,
       10.0                                                                AS daily_budget_usd,
       round(100 * sum(u.usage_quantity * p.pricing.default) / 10.0, 1)   AS pct_of_daily_budget
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date = current_date();
