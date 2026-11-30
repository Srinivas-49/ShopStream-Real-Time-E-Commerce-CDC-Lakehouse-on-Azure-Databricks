# Databricks notebook source
import contextlib
import io
import time

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
SCRATCH = f"{CATALOG}.ops"

orders = (spark.range(0, 2_000_000)
          .withColumn("customer_id", (F.col("id") % 10_000).cast("int"))
          .withColumn("amount", (F.rand(seed=1) * 500).cast("decimal(10,2)"))
          .withColumn("date_key", (20260101 + F.col("id") % 30).cast("int")))
customers = (spark.range(0, 10_000).withColumnRenamed("id", "customer_id")
             .withColumn("customer_id", F.col("customer_id").cast("int"))
             .withColumn("segment", F.when(F.col("customer_id") % 3 == 0, "GOLD").otherwise("SILVER")))

def plan(df, mode="formatted"):
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain(mode=mode)
    return buffer.getvalue()

# COMMAND ----------

sc = spark.sparkContext
print("default parallelism (total cores):", sc.defaultParallelism)
print("partitions of the orders DataFrame:", orders.rdd.getNumPartitions())

def jobs_stages_tasks(label, df):
    sc.setJobGroup(label, label)
    df.write.format("noop").mode("overwrite").save()
    tracker = sc.statusTracker()
    stage_tasks = [tracker.getStageInfo(stage).numTasks
                   for job in tracker.getJobIdsForGroup(label)
                   for stage in tracker.getJobInfo(job).stageIds if tracker.getStageInfo(stage)]
    print(f"{label:34} stages={len(stage_tasks)}  tasks per stage={stage_tasks}")

jobs_stages_tasks("narrow: filter + withColumn", orders.filter("amount > 100").withColumn("vat", F.col("amount") * 0.2))
jobs_stages_tasks("wide: groupBy customer_id", orders.groupBy("customer_id").count())

# COMMAND ----------

narrow = orders.filter("amount > 100").withColumn("vat", F.col("amount") * 0.2)
wide = orders.groupBy("customer_id").agg(F.sum("amount").alias("total"))
print("narrow plan has a shuffle (Exchange)?", "Exchange" in plan(narrow))
print("wide plan has a shuffle (Exchange)?  ", "Exchange" in plan(wide))

spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.sql.adaptive.enabled", "false")
jobs_stages_tasks("groupBy, AQE off", wide)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
jobs_stages_tasks("groupBy, AQE on", wide)

# COMMAND ----------

query = (orders.join(customers, "customer_id")
               .filter(F.col("segment") == "GOLD")
               .filter(F.col("amount") > F.lit(100) + F.lit(50))
               .select("customer_id", "amount"))
extended = plan(query, "extended")
optimized = extended.split("== Optimized Logical Plan ==")[1].split("== Physical Plan ==")[0]
print(optimized)
lines = optimized.splitlines()
join_line = next(i for i, line in enumerate(lines) if "Join" in line)
filters_below_join = [line.strip() for line in lines[join_line + 1:] if "Filter" in line]
print("constant folded to 150:", "150" in optimized)
print("filters pushed BELOW the join (applied before joining):", len(filters_below_join) > 0)

# COMMAND ----------

generated = plan(wide, "codegen")
print("whole-stage codegen used:", "WholeStageCodegen" in generated)
print(generated[:1500])

# COMMAND ----------

spark.conf.set("spark.sql.adaptive.enabled", "false")
for hint in ["broadcast", "merge", "shuffle_hash"]:
    joined = orders.join(customers.hint(hint), "customer_id")
    physical = plan(joined)
    chosen = next(name for name in ["BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin"] if name in physical)
    print(f"hint {hint:13} -> {chosen}")
spark.conf.set("spark.sql.adaptive.enabled", "true")

# COMMAND ----------

orders.write.format("delta").mode("overwrite").partitionBy("date_key").saveAsTable(f"{SCRATCH}._dpp_fact")
(spark.range(20260101, 20260131).withColumnRenamed("id", "date_key")
      .withColumn("date_key", F.col("date_key").cast("int"))
      .withColumn("day_of_week", (F.col("date_key") % 7 + 1).cast("int"))
      .write.format("delta").mode("overwrite").saveAsTable(f"{SCRATCH}._dpp_dim"))
dpp_query = spark.sql(f"""
    SELECT sum(f.amount) FROM {SCRATCH}._dpp_fact f
    JOIN {SCRATCH}._dpp_dim d ON f.date_key = d.date_key
    WHERE d.day_of_week IN (6, 7)""")
print("dynamic partition pruning used:", "dynamicpruning" in plan(dpp_query).lower())

# COMMAND ----------

for key in ["spark.executor.memory", "spark.executor.memoryOverhead", "spark.memory.fraction",
            "spark.memory.storageFraction", "spark.memory.offHeap.enabled", "spark.sql.shuffle.partitions"]:
    print(f"{key:35} = {spark.conf.get(key, '(default)')}")

# COMMAND ----------

@F.udf(StringType())
def size_python(amount):
    return "big" if amount is not None and float(amount) > 250 else "small"

@F.pandas_udf(StringType())
def size_pandas(amount: pd.Series) -> pd.Series:
    return amount.astype(float).gt(250).map({True: "big", False: "small"})

def timed(label, df):
    start = time.time()
    df.agg(F.count_distinct("size")).collect()
    print(f"{label:22} {time.time() - start:6.2f} s")

sample = orders.limit(500_000).cache()
sample.count()
timed("Python UDF", sample.withColumn("size", size_python("amount")))
timed("pandas UDF (Arrow)", sample.withColumn("size", size_pandas("amount")))
timed("built-in when()", sample.withColumn("size", F.when(F.col("amount") > 250, "big").otherwise("small")))
sample.unpersist()

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {SCRATCH}._dpp_fact")
spark.sql(f"DROP TABLE IF EXISTS {SCRATCH}._dpp_dim")
