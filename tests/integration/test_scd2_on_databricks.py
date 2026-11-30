# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../../src"))

from pyspark.sql import functions as F
from shopstream.cdc import merge_scd1, merge_scd2

SCHEMA = "shopstream_dev.ci_tests"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
T2, T1 = f"{SCHEMA}.customers_scd2", f"{SCHEMA}.orders_scd1"
spark.sql(f"DROP TABLE IF EXISTS {T2}")
spark.sql(f"DROP TABLE IF EXISTS {T1}")
spark.sql(f"""CREATE TABLE {T2} (customer_sk BIGINT GENERATED ALWAYS AS IDENTITY, customer_id INT,
              city STRING, segment STRING, _hash STRING, effective_from TIMESTAMP,
              effective_to TIMESTAMP, is_current BOOLEAN, _seq BIGINT)""")
spark.sql(f"""CREATE TABLE {T1} (order_id BIGINT, status STRING, is_deleted BOOLEAN,
              _seq BIGINT, _updated_at TIMESTAMP)""")

def changes(rows):
    return (spark.createDataFrame(rows, "customer_id int, city string, segment string, _op string, _seq long, ts string")
            .withColumn("_event_ts", F.to_timestamp("ts")).drop("ts"))

# COMMAND ----------

b1 = changes([(1, "Austin", "GOLD", "c", 10, "2026-01-01 00:00:00"),
              (1, "Seattle", "GOLD", "u", 20, "2026-02-01 00:00:00"),
              (1, "Seattle", "GOLD", "u", 25, "2026-02-15 00:00:00"),
              (1, "Berlin", "SILVER", "u", 30, "2026-03-01 00:00:00"),
              (2, "London", "BRONZE", "c", 11, "2026-01-01 00:00:00")])
merge_scd2(spark, b1, T2, ["customer_id"], ["city", "segment"])
merge_scd2(spark, b1, T2, ["customer_id"], ["city", "segment"])

merge_scd2(spark, changes([(2, "London", "BRONZE", "d", 40, "2026-04-01 00:00:00")]), T2,
           ["customer_id"], ["city", "segment"])

hist = [(r.customer_id, r.city, r.is_current) for r in
        spark.table(T2).orderBy("customer_id", "effective_from").collect()]
assert hist == [(1, "Austin", False), (1, "Seattle", False), (1, "Berlin", True), (2, "London", False)], hist
assert spark.table(T2).filter("customer_id = 1 AND city = 'Austin'").first().effective_to is not None
print("SCD2 OK")

# COMMAND ----------

o = (spark.createDataFrame([(100, "PLACED", "c", 1), (100, "PAID", "u", 2), (100, "SHIPPED", "u", 3)],
                           "order_id long, status string, _op string, _seq long"))
merge_scd1(spark, o, T1, ["order_id"], ["status"])
merge_scd1(spark, o.filter("_seq = 1"), T1, ["order_id"], ["status"])
assert spark.table(T1).first().status == "SHIPPED"
print("SCD1 OK")
