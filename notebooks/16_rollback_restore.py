# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))

dbutils.widgets.dropdown("action", "bookmark", ["bookmark", "restore_to_bookmark", "show"])
dbutils.widgets.text("bookmark_name", "pre_deploy")
dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
action, name = dbutils.widgets.get("action"), dbutils.widgets.get("bookmark_name")

TABLES = [f"{SILVER}.orders", f"{SILVER}.order_items", f"{SILVER}.customers_scd2",
          f"{SILVER}.products_scd2", f"{GOLD}.fact_order_items", f"{GOLD}.agg_daily_sales"]

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.version_bookmarks (
  bookmark STRING, table_name STRING, version BIGINT, created_at TIMESTAMP)""")

# COMMAND ----------

if action == "bookmark":
    for t in TABLES:
        if not spark.catalog.tableExists(t):
            print(f"skip {t}: not created yet (first deployment)")
            continue
        v = spark.sql(f"DESCRIBE HISTORY {t} LIMIT 1").first()["version"]
        spark.sql(f"INSERT INTO {OPS}.version_bookmarks VALUES ('{name}', '{t}', {v}, current_timestamp())")
        print(f"bookmarked {t} @ v{v}")

# COMMAND ----------

if action == "restore_to_bookmark":
    rows = spark.sql(f"""SELECT table_name, version FROM {OPS}.version_bookmarks
                         WHERE bookmark = '{name}'
                         QUALIFY row_number() OVER (PARTITION BY table_name ORDER BY created_at DESC) = 1
                      """).collect()
    for r in rows:
        spark.sql(f"RESTORE TABLE {r.table_name} TO VERSION AS OF {r.version}")
        print(f"restored {r.table_name} -> v{r.version}")

# COMMAND ----------

if action == "show":
    if spark.catalog.tableExists(f"{SILVER}.orders"):
        display(spark.sql(f"DESCRIBE HISTORY {SILVER}.orders"))
    display(spark.sql(f"SELECT * FROM {OPS}.version_bookmarks ORDER BY created_at DESC LIMIT 50"))
