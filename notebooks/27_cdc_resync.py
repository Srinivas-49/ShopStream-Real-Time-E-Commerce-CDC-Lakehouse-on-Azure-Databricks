# Databricks notebook source
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.cdc import merge_scd1, merge_scd2, parse_debezium
from shopstream.cdc_tables import TABLES
from shopstream.dq import quarantine_bad_rows
from shopstream.ops import ensure_ops_tables, log_run, raise_alert, sql_with_retry

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("resync_since", "2026-11-28 10:00:00")
dbutils.widgets.text("tables", "orders,order_items,customers,products")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, OPS = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.ops"
SINCE = dbutils.widgets.get("resync_since")
ensure_ops_tables(spark, OPS)

# COMMAND ----------

for name in [t.strip() for t in dbutils.widgets.get("tables").split(",") if t.strip()]:
    t = TABLES[name]
    key = t["key"]
    target = f"{SILVER}.{name}" if t["mode"] == "scd1" else f"{SILVER}.{name}_scd2"
    started_at = datetime.now(timezone.utc)
    try:
        snapshot_raw = (spark.table(f"{BRONZE}.kafka_cdc")
                        .filter(F.col("topic") == f"cdc.public.{name}")
                        .filter(F.col("_ingested_at") >= F.lit(SINCE).cast("timestamp"))
                        .filter(F.get_json_object("value", "$.op") == "r"))
        snapshot = parse_debezium(snapshot_raw, t["columns"])
        for column, data_type in t["cast"].items():
            snapshot = snapshot.withColumn(column, F.col(column).cast(data_type))
        snapshot = quarantine_bad_rows(spark, snapshot, t["rules"], OPS, f"resync.{name}").cache()

        rows = snapshot.count()
        if rows == 0:
            print(f"{name}: no snapshot rows after {SINCE} - did the snapshot run? skipped")
            continue
        snapshot_seq = snapshot.agg(F.min("_seq")).first()[0]

        sql_with_retry(spark, f"UPDATE {target} SET _seq = {snapshot_seq - 1} WHERE _seq >= {snapshot_seq}")

        if t["mode"] == "scd1":
            other_columns = [c for c in t["columns"] if c != key]
            merge_scd1(spark, snapshot, target, [key], other_columns)
        else:
            merge_scd2(spark, snapshot, target, [key], t["tracked"])

        snapshot.select(key).distinct().createOrReplaceTempView("snapshot_keys")
        if t["mode"] == "scd1":
            sql_with_retry(spark, f"""
                MERGE INTO {target} tgt USING snapshot_keys s ON tgt.{key} = s.{key}
                WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted THEN
                     UPDATE SET is_deleted = true, _updated_at = current_timestamp()""")
        else:
            sql_with_retry(spark, f"""
                MERGE INTO {target} tgt USING snapshot_keys s ON tgt.{key} = s.{key}
                WHEN NOT MATCHED BY SOURCE AND tgt.is_current THEN
                     UPDATE SET is_current = false, effective_to = current_timestamp()""")

        print(f"{name}: resynced from {rows} snapshot rows (snapshot position {snapshot_seq})")
        log_run(spark, OPS, "recovery", f"cdc_resync_{name}", "SUCCESS", started_at, rows_in=rows,
                details={"since": SINCE, "snapshot_seq": snapshot_seq})
        snapshot.unpersist()
    except Exception as e:
        log_run(spark, OPS, "recovery", f"cdc_resync_{name}", "FAILED", started_at, error=e)
        raise

raise_alert(spark, OPS, "recovery", "info", f"CDC resync finished (snapshot since {SINCE})")
