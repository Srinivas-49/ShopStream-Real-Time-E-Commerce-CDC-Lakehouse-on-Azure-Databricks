# Databricks notebook source
import json
import os
import sys
from datetime import datetime, timezone

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run, raise_alert, resolve_alerts

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
OPS = f"{CATALOG}.ops"
ensure_ops_tables(spark, OPS)

with open(os.path.abspath("../config/data_slas.json")) as f:
    FRESHNESS = json.load(f)["freshness"]

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.freshness_results (
    checked_at TIMESTAMP, table_name STRING, last_data_at TIMESTAMP, minutes_old DOUBLE,
    max_minutes INT, severity STRING, status STRING)
  CLUSTER BY (checked_at)""")

# COMMAND ----------

started_at = datetime.now(timezone.utc)
results = []

for sla in FRESHNESS:
    table = f"{CATALOG}.{sla['table']}"

    if not spark.catalog.tableExists(table):
        last_data_at, minutes_old, status = None, None, "MISSING"
    else:
        row = spark.sql(f"""
            SELECT max({sla['column']}) AS last_data_at,
                   (unix_timestamp(current_timestamp()) - unix_timestamp(max({sla['column']}))) / 60 AS minutes_old
            FROM {table}""").first()
        last_data_at, minutes_old = row["last_data_at"], row["minutes_old"]

        if minutes_old is None:
            status = "EMPTY"
        elif minutes_old > sla["max_minutes"]:
            status = "STALE"
        else:
            status = "FRESH"

    results.append((datetime.now(timezone.utc), sla["table"], last_data_at,
                    float(minutes_old) if minutes_old is not None else None,
                    sla["max_minutes"], sla["severity"], status))

    if status != "FRESH":
        age = f"{minutes_old:.0f} min old" if minutes_old is not None else status.lower()
        raise_alert(spark, OPS, "freshness", sla["severity"],
                    f"{sla['table']} is {age} (limit {sla['max_minutes']} min)",
                    {"table": sla["table"], "status": status, "minutes_old": minutes_old},
                    dedup_key=f"freshness:{sla['table']}")
    else:
        resolve_alerts(spark, OPS, f"freshness:{sla['table']}")
    print(f"{status:8} {sla['table']:30} {minutes_old if minutes_old is not None else '-'} / {sla['max_minutes']} min")

(spark.createDataFrame(results, spark.table(f"{OPS}.freshness_results").schema)
      .write.format("delta").mode("append").saveAsTable(f"{OPS}.freshness_results"))

stale = [r[1] for r in results if r[6] != "FRESH"]
log_run(spark, OPS, "monitoring", "freshness_checks", "SUCCESS", started_at,
        rows_out=len(results), details={"not_fresh": stale})
