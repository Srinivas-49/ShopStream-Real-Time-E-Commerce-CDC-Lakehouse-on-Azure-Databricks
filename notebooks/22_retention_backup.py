# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run, raise_alert

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("action", "apply_retention_and_backup",
                         ["apply_retention_and_backup", "restore_drill", "restore_table"])
dbutils.widgets.text("table", "silver.customers_scd2")
dbutils.widgets.text("backup_version", "")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BACKUP = f"{CATALOG}_backup"
OPS = f"{CATALOG}.ops"
ACTION = dbutils.widgets.get("action")
ensure_ops_tables(spark, OPS)

# COMMAND ----------

RETENTION = {
    "bronze.kafka_clickstream":   ("30 days", "7 days"),
    "bronze.kafka_cdc":           ("30 days", "7 days"),
    "silver.clickstream":         ("30 days", "14 days"),
    "silver.orders":              ("30 days", "14 days"),
    "silver.order_items":         ("30 days", "14 days"),
    "silver.customers_scd2":      ("60 days", "14 days"),
    "silver.products_scd2":       ("60 days", "14 days"),
    "gold.fact_order_items":      ("30 days", "7 days"),
    "gold.order_status_history":  ("30 days", "14 days"),
    "ops.watermarks":             ("90 days", "30 days"),
}

BACKUP_TABLES = ["silver.customers_scd2", "silver.products_scd2", "silver.orders", "silver.order_items",
                 "silver.suppliers", "gold.fact_order_items", "gold.order_status_history", "ops.watermarks"]
BACKUP_KEEP = "14 days"

# COMMAND ----------

if ACTION == "apply_retention_and_backup":
    started_at = datetime.now(timezone.utc)

    for table, (history, files) in RETENTION.items():
        if spark.catalog.tableExists(f"{CATALOG}.{table}"):
            spark.sql(f"""ALTER TABLE {CATALOG}.{table} SET TBLPROPERTIES (
                'delta.logRetentionDuration' = 'interval {history}',
                'delta.deletedFileRetentionDuration' = 'interval {files}')""")
            print(f"retention {table}: history {history}, files {files}")

    spark.sql(f"CREATE CATALOG IF NOT EXISTS {BACKUP}")
    for schema in ("silver", "gold", "ops"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BACKUP}.{schema}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.backup_runs (
        backed_up_at TIMESTAMP, table_name STRING, source_version BIGINT, backup_version BIGINT,
        copied_files BIGINT, copied_bytes BIGINT, status STRING, error STRING)""")

    failed = []
    for table in BACKUP_TABLES:
        source, target = f"{CATALOG}.{table}", f"{BACKUP}.{table}"
        if not spark.catalog.tableExists(source):
            continue
        try:
            source_version = spark.sql(f"DESCRIBE HISTORY {source} LIMIT 1").first()["version"]
            metrics = spark.sql(f"CREATE OR REPLACE TABLE {target} DEEP CLONE {source}").first().asDict()
            spark.sql(f"""ALTER TABLE {target} SET TBLPROPERTIES (
                'delta.logRetentionDuration' = 'interval {BACKUP_KEEP}',
                'delta.deletedFileRetentionDuration' = 'interval {BACKUP_KEEP}')""")
            backup_version = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()["version"]
            row = (datetime.now(timezone.utc), table, source_version, backup_version,
                   int(metrics.get("num_copied_files") or 0), int(metrics.get("copied_files_size") or 0),
                   "SUCCESS", None)
            print(f"backup {table}: source v{source_version} -> backup v{backup_version}, "
                  f"{row[4]} files copied")
        except Exception as e:
            failed.append(table)
            row = (datetime.now(timezone.utc), table, None, None, 0, 0, "FAILED", str(e)[:2000])
            raise_alert(spark, OPS, "backup", "critical", f"backup of {table} failed", {"error": str(e)[:500]})
        spark.createDataFrame([row], spark.table(f"{OPS}.backup_runs").schema) \
             .write.format("delta").mode("append").saveAsTable(f"{OPS}.backup_runs")

    for table in BACKUP_TABLES:
        if spark.catalog.tableExists(f"{BACKUP}.{table}"):
            spark.sql(f"VACUUM {BACKUP}.{table}")

    log_run(spark, OPS, "maintenance", "retention_backup", "FAILED" if failed else "SUCCESS",
            started_at, details={"failed": failed})
    if failed:
        raise Exception(f"backup failed for {failed}")

# COMMAND ----------

if ACTION == "restore_drill":
    table = dbutils.widgets.get("table")
    version = dbutils.widgets.get("backup_version")
    as_of = f"VERSION AS OF {version}" if version else ""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BACKUP}.drill")
    drill = f"{BACKUP}.drill.{table.replace('.', '_')}"
    spark.sql(f"CREATE OR REPLACE TABLE {drill} DEEP CLONE {BACKUP}.{table} {as_of}")
    restored = spark.table(drill).count()
    live = spark.table(f"{CATALOG}.{table}").count()
    print(f"drill: restored {restored} rows into {drill}; live table has {live} rows")
    spark.sql(f"DROP TABLE {drill}")
    raise_alert(spark, OPS, "backup", "info", f"restore drill OK for {table} ({restored} rows restored)")

# COMMAND ----------

if ACTION == "restore_table":
    table = dbutils.widgets.get("table")
    version = dbutils.widgets.get("backup_version")
    as_of = f"VERSION AS OF {version}" if version else ""
    spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{table} DEEP CLONE {BACKUP}.{table} {as_of}")
    raise_alert(spark, OPS, "backup", "warning", f"{table} was restored from backup {version or 'latest'}")
    display(spark.sql(f"DESCRIBE HISTORY {CATALOG}.{table} LIMIT 5"))
