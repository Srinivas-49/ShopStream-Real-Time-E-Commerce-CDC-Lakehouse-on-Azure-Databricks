# Databricks notebook source
from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
SCOPE = "shopstream-kv"

PG_URL = f"jdbc:postgresql://{dbutils.secrets.get(SCOPE, 'pg-host')}:5432/shopdb?sslmode=prefer"
PG_USER = dbutils.secrets.get(SCOPE, "pg-user")
PG_PASSWORD = dbutils.secrets.get(SCOPE, "pg-password")

bounds = (spark.read.format("jdbc").option("url", PG_URL)
          .option("user", PG_USER).option("password", PG_PASSWORD)
          .option("query", "SELECT min(order_id) AS lo, max(order_id) AS hi FROM orders")
          .load().first())

orders = (spark.read.format("jdbc").option("url", PG_URL)
          .option("user", PG_USER).option("password", PG_PASSWORD)
          .option("dbtable", "public.orders")
          .option("partitionColumn", "order_id")
          .option("lowerBound", bounds["lo"])
          .option("upperBound", bounds["hi"] + 1)
          .option("numPartitions", 8)
          .option("fetchsize", 10000)
          .load()
          .withColumn("_snapshot_ts", F.current_timestamp()))

orders.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
      .saveAsTable(f"{CATALOG}.bronze.pg_orders_snapshot")
print(spark.table(f"{CATALOG}.bronze.pg_orders_snapshot").count(), "rows in snapshot")
