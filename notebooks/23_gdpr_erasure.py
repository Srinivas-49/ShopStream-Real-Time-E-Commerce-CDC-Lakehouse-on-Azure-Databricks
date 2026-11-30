# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run, raise_alert, sql_with_retry

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("add_request_for_customer_id", "")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
OPS = f"{CATALOG}.ops"
CATALOGS_TO_CLEAN = [CATALOG, f"{CATALOG}_backup"]
ensure_ops_tables(spark, OPS)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.erasure_requests (
    request_id STRING, customer_id INT, requested_at TIMESTAMP, status STRING, completed_at TIMESTAMP)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.erasure_log (
    request_id STRING, catalog_name STRING, table_name STRING, action STRING,
    rows_affected BIGINT, executed_at TIMESTAMP)""")

new_id = dbutils.widgets.get("add_request_for_customer_id").strip()
if new_id:
    spark.sql(f"""INSERT INTO {OPS}.erasure_requests
                  SELECT uuid(), {int(new_id)}, current_timestamp(), 'PENDING', CAST(NULL AS TIMESTAMP)""")

# COMMAND ----------

ERASURE_STEPS = [
    ("silver.customers_scd2", "anonymize", """
        UPDATE {c}.silver.customers_scd2
        SET first_name = 'ERASED', last_name = 'ERASED', email = NULL, phone = NULL, city = 'ERASED'
        WHERE customer_id IN ({ids})"""),
    ("silver.reviews", "delete", "DELETE FROM {c}.silver.reviews WHERE customer_id IN ({ids})"),
    ("bronze.reviews", "delete", "DELETE FROM {c}.bronze.reviews WHERE customer_id IN ({ids})"),
    ("silver.clickstream", "unlink", "UPDATE {c}.silver.clickstream SET customer_id = NULL WHERE customer_id IN ({ids})"),
    ("bronze.kafka_clickstream", "delete", """
        DELETE FROM {c}.bronze.kafka_clickstream
        WHERE CAST(get_json_object(value, '$.customer_id') AS INT) IN ({ids})"""),
    ("bronze.kafka_cdc", "delete", """
        DELETE FROM {c}.bronze.kafka_cdc
        WHERE topic IN ('cdc.public.customers', 'cdc.public.orders')
          AND (CAST(get_json_object(value, '$.after.customer_id') AS INT) IN ({ids})
            OR CAST(get_json_object(value, '$.before.customer_id') AS INT) IN ({ids}))"""),
    ("ops.quarantine", "delete", """
        DELETE FROM {c}.ops.quarantine
        WHERE CAST(get_json_object(payload, '$.customer_id') AS INT) IN ({ids})"""),
]

# COMMAND ----------

started_at = datetime.now(timezone.utc)
requests = spark.sql(f"SELECT request_id, customer_id FROM {OPS}.erasure_requests WHERE status = 'PENDING'").collect()
print(f"{len(requests)} pending erasure request(s)")

if requests:
    ids = ",".join(str(int(r.customer_id)) for r in requests)
    log_rows = []
    try:
        existing_catalogs = {row[0] for row in spark.sql("SHOW CATALOGS").collect()}
        for catalog in CATALOGS_TO_CLEAN:
            if catalog not in existing_catalogs:
                print(f"skip {catalog}: catalog does not exist")
                continue
            for table, action, statement in ERASURE_STEPS:
                if not spark.catalog.tableExists(f"{catalog}.{table}"):
                    continue
                result = sql_with_retry(spark, statement.format(c=catalog, ids=ids))
                affected = int(result.first()[0]) if result is not None and result.columns else 0
                spark.sql(f"REORG TABLE {catalog}.{table} APPLY (PURGE)")
                for r in requests:
                    log_rows.append((r.request_id, catalog, table, action, affected, datetime.now(timezone.utc)))
                print(f"{catalog}.{table}: {action}, {affected} row(s)")

        (spark.createDataFrame(log_rows, spark.table(f"{OPS}.erasure_log").schema)
              .write.format("delta").mode("append").saveAsTable(f"{OPS}.erasure_log"))
        spark.sql(f"""UPDATE {OPS}.erasure_requests SET status = 'DONE', completed_at = current_timestamp()
                      WHERE status = 'PENDING' AND customer_id IN ({ids})""")
        log_run(spark, OPS, "governance", "gdpr_erasure", "SUCCESS", started_at, rows_out=len(requests))
    except Exception as e:
        raise_alert(spark, OPS, "gdpr", "critical", f"GDPR erasure failed for customers {ids}", {"error": str(e)[:500]})
        log_run(spark, OPS, "governance", "gdpr_erasure", "FAILED", started_at, error=e)
        raise
