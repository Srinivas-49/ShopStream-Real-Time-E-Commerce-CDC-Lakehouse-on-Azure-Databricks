# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))
from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
clicks = spark.table(f"{SILVER}.clickstream")
products = spark.table(f"{GOLD}.dim_product")

# COMMAND ----------

slow = clicks.groupBy("event_type").count()
fast = (clicks.filter(F.col("event_date") == F.current_date())
              .select("event_type")
              .groupBy("event_type").count())
fast.explain("formatted")

# COMMAND ----------

joined = clicks.join(F.broadcast(products.filter("is_current")), "product_id")
joined.explain()

# COMMAND ----------

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "auto")

# COMMAND ----------

SALT = 16
salted = (clicks.withColumn("salt", (F.rand() * SALT).cast("int"))
          .groupBy("product_id", "salt").agg(F.count("*").alias("c"))
          .groupBy("product_id").agg(F.sum("c").alias("events")))
display(salted.orderBy(F.desc("events")).limit(10))

# COMMAND ----------

from pyspark.sql.types import StringType

@F.udf(StringType())
def bucket_udf(price):
    return "high" if price and price > 100 else "low"

slow_df = clicks.withColumn("bucket", bucket_udf("price"))
fast_df = clicks.withColumn("bucket", F.when(F.col("price") > 100, "high").otherwise("low"))

# COMMAND ----------

today = clicks.filter(F.col("event_date") == F.current_date()).cache()
today.count()
by_type = today.groupBy("event_type").count()
by_device = today.groupBy("device").count()
today.unpersist()

# COMMAND ----------

spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

# COMMAND ----------

if clicks.filter("price < 0").isEmpty():
    print("no negative prices")
