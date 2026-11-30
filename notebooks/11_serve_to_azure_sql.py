# Databricks notebook source
import os
import sys
import time
from datetime import datetime, timezone

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("days_back", "3")
ENV = dbutils.widgets.get("env")
CATALOG = f"shopstream_{ENV}"
GOLD, OPS = f"{CATALOG}.gold", f"{CATALOG}.ops"
SCOPE = "shopstream-kv"
ensure_ops_tables(spark, OPS)

JDBC_URL = (f"jdbc:sqlserver://{dbutils.secrets.get(SCOPE, 'azsql-host')}:1433;database=sql-shopstream-{ENV};"
            "encrypt=true;trustServerCertificate=false;loginTimeout=60;")
JDBC_USER = dbutils.secrets.get(SCOPE, "azsql-user")
JDBC_PASSWORD = dbutils.secrets.get(SCOPE, "azsql-password")

# COMMAND ----------

CREATE_TABLE_SQL = """
IF OBJECT_ID('dbo.daily_sales') IS NULL
CREATE TABLE dbo.daily_sales (
  [date] DATE NOT NULL, category NVARCHAR(50) NOT NULL, country NVARCHAR(10) NOT NULL,
  segment NVARCHAR(20) NOT NULL, orders BIGINT, units BIGINT, revenue_usd DECIMAL(18,2),
  loaded_at DATETIME2 DEFAULT SYSUTCDATETIME(),
  CONSTRAINT pk_daily_sales PRIMARY KEY ([date], category, country, segment));
"""
MERGE_SQL = """
MERGE dbo.daily_sales AS t
USING dbo.stg_daily_sales AS s
  ON t.[date] = s.[date] AND t.category = s.category AND t.country = s.country AND t.segment = s.segment
WHEN MATCHED THEN UPDATE SET t.orders = s.orders, t.units = s.units,
     t.revenue_usd = s.revenue_usd, t.loaded_at = SYSUTCDATETIME()
WHEN NOT MATCHED THEN INSERT ([date], category, country, segment, orders, units, revenue_usd)
     VALUES (s.[date], s.category, s.country, s.segment, s.orders, s.units, s.revenue_usd);
"""

def run_tsql(sql):
    for attempt in range(4):
        conn = None
        try:
            conn = spark._sc._jvm.java.sql.DriverManager.getConnection(JDBC_URL, JDBC_USER, JDBC_PASSWORD)
            conn.setAutoCommit(False)
            conn.createStatement().execute(sql)
            conn.commit()
            return
        except Exception as e:
            if conn is not None:
                conn.rollback()
            if attempt == 3:
                raise
            print(f"T-SQL failed ({str(e)[:120]}), retry in {15 * 2 ** attempt}s")
            time.sleep(15 * 2 ** attempt)
        finally:
            if conn is not None:
                conn.close()

# COMMAND ----------

started_at = datetime.now(timezone.utc)
try:
    run_tsql(CREATE_TABLE_SQL)

    days = int(dbutils.widgets.get("days_back"))
    df = spark.sql(f"""SELECT date, category, country, segment, orders, units,
                              CAST(revenue_usd AS DECIMAL(18,2)) AS revenue_usd
                       FROM {GOLD}.agg_daily_sales
                       WHERE date >= current_date() - INTERVAL {days} DAYS""")

    (df.coalesce(4)
       .write.format("jdbc").mode("overwrite")
       .option("url", JDBC_URL).option("dbtable", "dbo.stg_daily_sales")
       .option("user", JDBC_USER).option("password", JDBC_PASSWORD)
       .option("truncate", "true")
       .option("batchsize", 5000)
       .save())

    run_tsql(MERGE_SQL)
    log_run(spark, OPS, "serve", "azsql_daily_sales", "SUCCESS", started_at, rows_out=df.count())
except Exception as e:
    log_run(spark, OPS, "serve", "azsql_daily_sales", "FAILED", started_at, error=e)
    raise
