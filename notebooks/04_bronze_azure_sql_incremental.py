# Databricks notebook source
import json
import os
import sys
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.text("env", "dev")
ENV = dbutils.widgets.get("env")
CATALOG = f"shopstream_{ENV}"
BRONZE, OPS = f"{CATALOG}.bronze", f"{CATALOG}.ops"
RUN_ID = str(uuid.uuid4())
ensure_ops_tables(spark, OPS)

with open(os.path.abspath("../config/azure_sql_sources.json")) as f:
    SOURCES = json.load(f)["sources"]

# COMMAND ----------

SCOPE = "shopstream-kv"
JDBC_URL = (f"jdbc:sqlserver://{dbutils.secrets.get(SCOPE, 'azsql-host')}:1433;"
            f"database=sql-shopstream-{ENV};"
            "encrypt=true;trustServerCertificate=false;hostNameInCertificate=*.database.windows.net;"
            "loginTimeout=60;")
dbutils.widgets.dropdown("sql_auth", "sql_login", ["sql_login", "entra_token"])
SQL_AUTH = dbutils.widgets.get("sql_auth")

if SQL_AUTH == "sql_login":
    LOGIN_OPTIONS = {"user": dbutils.secrets.get(SCOPE, "azsql-user"),
                     "password": dbutils.secrets.get(SCOPE, "azsql-password")}
else:
    try:
        credential = dbutils.credentials.getServiceCredentialsProvider("shopstream-sql")
    except Exception:
        from azure.identity import ClientSecretCredential
        credential = ClientSecretCredential(dbutils.secrets.get(SCOPE, "sp-tenant-id"),
                                            dbutils.secrets.get(SCOPE, "sp-client-id"),
                                            dbutils.secrets.get(SCOPE, "sp-client-secret"))
    LOGIN_OPTIONS = {"accessToken": credential.get_token("https://database.windows.net/.default").token}

def read_azure_sql(query, parallel_options=None):
    reader = (spark.read.format("jdbc")
              .option("url", JDBC_URL)
              .options(**LOGIN_OPTIONS)
              .option("fetchsize", 10000))
    if parallel_options:
        reader = reader.option("dbtable", f"({query}) AS src").options(**parallel_options)
    else:
        reader = reader.option("query", query)
    return reader.load()

# COMMAND ----------

failed_tables = []

for src in SOURCES:
    table = src["table"]
    name = table.split(".")[1]
    key = src["primary_key"]
    wm_type = src["watermark_type"]
    wm_col = src.get("watermark_column")
    bronze_table = f"{BRONZE}.azsql_{name}"
    started_at = datetime.now(timezone.utc)
    status, error, rows_written, details = "SUCCESS", None, 0, {"watermark_type": wm_type}
    print(f"\n===== {table}  ({wm_type})")

    try:
        found = spark.sql(f"SELECT watermark_value FROM {OPS}.watermarks "
                          f"WHERE source = 'azsql.{name}'").collect()
        old_wm = found[0][0] if found else None

        parallel = None

        if wm_type == "timestamp":
            new_wm = read_azure_sql(
                f"SELECT CONVERT(VARCHAR(23), MAX({wm_col}), 121) AS v FROM {table}").first()["v"]
            low = old_wm or "1900-01-01 00:00:00.000"
            lookback = src.get("lookback_minutes", 0)
            query = (f"SELECT * FROM {table} "
                     f"WHERE {wm_col} >  DATEADD(MINUTE, -{lookback}, CAST('{low}' AS DATETIME2(3))) "
                     f"AND   {wm_col} <= CAST('{new_wm}' AS DATETIME2(3))")
            txn_version = int(datetime.strptime(new_wm, "%Y-%m-%d %H:%M:%S.%f")
                              .replace(tzinfo=timezone.utc).timestamp() * 1000) if new_wm else 0

        elif wm_type == "rowversion":
            new_wm = str(read_azure_sql(
                "SELECT CAST(MIN_ACTIVE_ROWVERSION() AS BIGINT) - 1 AS v").first()["v"])
            low = old_wm or "0"
            query = (f"SELECT *, CAST({wm_col} AS BIGINT) AS _rowversion FROM {table} "
                     f"WHERE {wm_col} >  CAST(CAST({low} AS BIGINT) AS BINARY(8)) "
                     f"AND   {wm_col} <= CAST(CAST({new_wm} AS BIGINT) AS BINARY(8))")
            txn_version = int(new_wm)

        elif wm_type == "identity":
            max_id = read_azure_sql(f"SELECT MAX({wm_col}) AS v FROM {table}").first()["v"]
            new_wm = str(max_id) if max_id is not None else None
            low = old_wm or "0"
            query = f"SELECT * FROM {table} WHERE {wm_col} > {low} AND {wm_col} <= {new_wm}"
            parallel = {"partitionColumn": wm_col,
                        "lowerBound": int(low) + 1,
                        "upperBound": int(new_wm or 0) + 1,
                        "numPartitions": src.get("parallel_reads", 4)}
            txn_version = int(new_wm or 0)

        elif wm_type == "change_tracking":
            versions = read_azure_sql(
                f"SELECT CHANGE_TRACKING_CURRENT_VERSION() AS cur, "
                f"CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('{table}')) AS min_valid").first()
            new_wm = str(versions["cur"])
            if old_wm is None or int(old_wm) < versions["min_valid"]:
                print("full reload (first run or change tracking history expired)")
                details["full_reload"] = True
                query = f"SELECT 'I' AS _ct_operation, CAST({new_wm} AS BIGINT) AS _ct_version, t.* FROM {table} t"
            else:
                query = (f"SELECT ct.SYS_CHANGE_OPERATION AS _ct_operation, "
                         f"       ct.SYS_CHANGE_VERSION   AS _ct_version, "
                         f"       ct.{key} AS _ct_key, t.* "
                         f"FROM CHANGETABLE(CHANGES {table}, {old_wm}) AS ct "
                         f"LEFT JOIN {table} AS t ON t.{key} = ct.{key} "
                         f"WHERE ct.SYS_CHANGE_VERSION <= {new_wm}")
            txn_version = int(new_wm)

        else:
            raise ValueError(f"unknown watermark_type {wm_type}")

        details.update({"from": old_wm, "to": new_wm})

        if new_wm is None or new_wm == old_wm:
            print("no changes since last run")
            status = "SKIPPED"
            continue

        df = read_azure_sql(query, parallel)

        if wm_type == "rowversion":
            df = df.drop(wm_col)
        if "_ct_key" in df.columns:
            df = df.withColumn(key, F.coalesce(F.col(key), F.col("_ct_key"))).drop("_ct_key")
        is_deleted = (F.col("_ct_operation") == "D") if "_ct_operation" in df.columns else F.lit(False)
        df = (df.withColumn("_is_deleted", is_deleted)
                .withColumn("_source_table", F.lit(table))
                .withColumn("_watermark_from", F.lit(old_wm).cast("string"))
                .withColumn("_watermark_to", F.lit(new_wm).cast("string"))
                .withColumn("_extracted_at", F.current_timestamp())
                .withColumn("_run_id", F.lit(RUN_ID)))

        (df.write.format("delta")
           .mode("append")
           .option("mergeSchema", "true")
           .option("txnAppId", f"azsql_{name}")
           .option("txnVersion", txn_version)
           .saveAsTable(bronze_table))

        last_commit = spark.sql(f"DESCRIBE HISTORY {bronze_table} LIMIT 1").first()
        rows_written = int(last_commit["operationMetrics"].get("numOutputRows", 0))
        print(f"rows written: {rows_written}")

        spark.sql(f"""
            MERGE INTO {OPS}.watermarks t
            USING (SELECT 'azsql.{name}' AS source, '{new_wm}' AS watermark_value) s
            ON t.source = s.source
            WHEN MATCHED THEN UPDATE SET t.watermark_value = s.watermark_value,
                                         t.updated_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT (source, watermark_value, updated_at)
                                  VALUES (s.source, s.watermark_value, current_timestamp())""")

    except Exception as e:
        status, error = "FAILED", str(e)[:4000]
        failed_tables.append(table)
        print(f"FAILED: {error[:500]}")

    finally:
        log_run(spark, OPS, "bronze", f"azsql_{name}", status, started_at,
                rows_out=rows_written, error=error, details=details)

# COMMAND ----------

if failed_tables:
    raise Exception(f"Azure SQL ingestion failed for: {failed_tables}")

display(spark.sql(f"SELECT * FROM {OPS}.watermarks WHERE source LIKE 'azsql.%' ORDER BY source"))
