import argparse
import json
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pyspark.sql import SparkSession, functions as F
from delta import configure_spark_with_delta_pip

from shopstream.cdc import parse_debezium, merge_scd1, merge_scd2
from shopstream.cdc_tables import TABLES
from shopstream.dq import apply_rules

p = argparse.ArgumentParser()
p.add_argument("--orders", type=int, default=200_000)
p.add_argument("--customers", type=int, default=100_000)
p.add_argument("--out", default=None, help="write results JSON here")
p.add_argument("--master", default="local[*]", help="Spark master; local[*] uses every core")
p.add_argument("--shuffle-partitions", type=int, default=None, help="default: 2 x cores")
p.add_argument("--driver-memory", default="6g")
p.add_argument("--deletion-vectors", choices=["on", "off"], default="on")
args = p.parse_args()
shuffle_partitions = args.shuffle_partitions or 2 * (os.cpu_count() or 2)
table_props = ("TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
               if args.deletion_vectors == "on" else "")

wh = tempfile.mkdtemp(prefix="shopstream_bench_")
spark = configure_spark_with_delta_pip(
    SparkSession.builder.master(args.master).appName("shopstream-benchmark")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.warehouse.dir", wh)
    .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.driver.memory", args.driver_memory)).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
R = {"spark": spark.version, "cores": os.cpu_count(), "master": args.master,
     "spark_threads": spark.sparkContext.defaultParallelism, "shuffle_partitions": shuffle_partitions,
     "deletion_vectors": args.deletion_vectors, "driver_memory": args.driver_memory}


def timed(fn):
    t = time.perf_counter()
    out = fn()
    return out, round(time.perf_counter() - t, 2)


def table_version(table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version


def merge_metrics_since(table, version):
    keys = ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")
    commits = (spark.sql(f"DESCRIBE HISTORY {table}")
               .where(f"version > {version} AND operation = 'MERGE'").collect())
    totals = {k: sum(int(c.operationMetrics.get(k, 0)) for c in commits) for k in keys}
    return {**totals, "merge_commits": len(commits)}


def rows_changed_since(table, version):
    before = spark.sql(f"SELECT * FROM {table} VERSION AS OF {version}")
    after = spark.table(table)
    return before.exceptAll(after).count() + after.exceptAll(before).count()


spec = TABLES["orders"]
COLS, KEY = spec["columns"], spec["key"]
STATUSES = F.array(*[F.lit(s) for s in ("PLACED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED")])


def debezium(df, op_col):
    row = F.struct(*[F.col(c).cast("string").alias(c) for c in COLS])
    return df.select(F.to_json(F.struct(
        F.when(F.col(op_col) == "d", row).alias("before"),
        F.when(F.col(op_col) != "d", row).alias("after"),
        F.col(op_col).alias("op"),
        F.struct(F.col("lsn").alias("lsn"), (F.col("lsn") * 10).alias("ts_ms")).alias("source"))).alias("value"))


N = args.orders
base = (spark.range(1, N + 1).withColumnRenamed("id", "order_id")
        .withColumn("customer_id", (F.col("order_id") % 50_000 + 1).cast("int"))
        .withColumn("status", F.lit("PLACED"))
        .withColumn("currency", F.element_at(F.array(F.lit("GBP"), F.lit("EUR"), F.lit("USD")),
                                             (F.col("order_id") % 3 + 1).cast("int")))
        .withColumn("order_ts", F.lit("2026-11-01 10:00:00"))
        .withColumn("updated_at", F.lit("2026-11-01 10:00:00"))
        .withColumn("lsn", F.col("order_id") * 10)
        .withColumn("op", F.lit("c")))
base = base.withColumn("status", F.when(F.col("order_id") % 200 == 0, F.lit("??")).otherwise(F.col("status")))
dups1 = base.filter(F.col("order_id") % 50 == 0)
malformed = spark.range(N // 1000).select(F.lit('{"broken json').alias("value"))

batch1 = debezium(base.unionByName(dups1), "op").unionByName(malformed).cache()
R["batch1_messages"] = batch1.count()

spark.sql(f"""CREATE TABLE orders (order_id BIGINT, customer_id INT, status STRING, currency STRING,
             order_ts TIMESTAMP, updated_at TIMESTAMP, is_deleted BOOLEAN, _seq BIGINT, _updated_at TIMESTAMP)
             USING DELTA {table_props}""")


def process(bronze, label):
    parsed = parse_debezium(bronze, COLS)
    typed = parsed
    for c, t in spec["cast"].items():
        typed = typed.withColumn(c, F.col(c).cast(t))
    valid, bad, counts = apply_rules(typed, spec["rules"])
    n_parsed, n_bad = parsed.count(), bad.count()
    merge_scd1(spark, valid.drop("_dq_warnings"), "orders", [KEY], [c for c in COLS if c != KEY])
    return {"parsed": n_parsed, "quarantined": n_bad, "malformed_dropped": bronze.count() - n_parsed,
            "rule_counts": {k: v for k, v in counts.items() if v}}


v0 = table_version("orders")
r1, s1 = timed(lambda: process(batch1, "initial"))
R["batch1"] = {**r1, "seconds": s1, "msgs_per_s": round(R["batch1_messages"] / s1), **merge_metrics_since("orders", v0)}

upd = (base.filter(F.col("order_id") % 5 == 0).filter(F.col("order_id") % 200 != 0)
       .withColumn("status", F.element_at(STATUSES, (F.col("order_id") % 4 + 2).cast("int")))
       .withColumn("updated_at", F.lit("2026-11-02 09:00:00"))
       .withColumn("lsn", F.col("lsn") + 5_000_000).withColumn("op", F.lit("u")))
dels = (base.filter(F.col("order_id") % 100 == 1)
        .withColumn("lsn", F.col("lsn") + 6_000_000).withColumn("op", F.lit("d")))
dups2 = upd.filter(F.col("order_id") % 50 == 0)
stale = (base.filter(F.col("order_id") % 5 == 0).filter(F.col("order_id") % 200 != 0).filter(F.col("order_id") % 20 == 0)
         .withColumn("status", F.lit("CANCELLED")).withColumn("lsn", F.col("lsn") + 1))
batch2 = debezium(upd.unionByName(dels).unionByName(dups2).unionByName(stale), "op").cache()
R["batch2_messages"] = batch2.count()
v1 = table_version("orders")
r2, s2 = timed(lambda: process(batch2, "incremental"))
R["batch2"] = {**r2, "seconds": s2, "msgs_per_s": round(R["batch2_messages"] / s2), **merge_metrics_since("orders", v1)}

v2 = table_version("orders")
r3, s3 = timed(lambda: process(batch2, "replay"))
R["replay"] = {"seconds": s3, **merge_metrics_since("orders", v2), "rows_changed": rows_changed_since("orders", v2)}
assert R["replay"]["rows_changed"] == 0, R["replay"]
assert R["replay"]["numTargetRowsInserted"] == 0 and R["replay"]["numTargetRowsUpdated"] == 0, R["replay"]

all_events = parse_debezium(batch1.unionByName(batch2), COLS)
newest = (all_events.groupBy(KEY).agg(F.max_by(F.struct("status", "_op"), "_seq").alias("v"))
          .select(F.col(KEY).cast("bigint").alias(KEY), "v.status", (F.col("v._op") == "d").alias("is_deleted"))
          .filter("status <> '??'"))
tgt = spark.table("orders").select(KEY, "status", "is_deleted")
R["orders_rows"] = tgt.count()
R["orders_mismatches"] = newest.exceptAll(tgt).count() + tgt.exceptAll(newest).count()
R["orders_duplicate_keys"] = tgt.groupBy(KEY).count().filter("count > 1").count()
R["stale_events_ignored"] = stale.count()
assert R["orders_mismatches"] == 0 and R["orders_duplicate_keys"] == 0, R

cspec = TABLES["customers"]
TRACK = cspec["tracked"]
spark.sql(f"""CREATE TABLE customers ({', '.join(f'{c} STRING' for c in TRACK)}, customer_id INT,
              _hash STRING, effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN, _seq BIGINT)
              USING DELTA {table_props}""")
C = args.customers


def cust(df, seq_off, ts):
    return (df.withColumn("first_name", F.concat(F.lit("fn"), F.col("customer_id")))
              .withColumn("last_name", F.lit("ln")).withColumn("email", F.concat(F.col("customer_id"), F.lit("@x.com")))
              .withColumn("phone", F.lit("0"))
              .withColumn("country", F.lit("GB")).withColumn("segment", F.lit("BRONZE"))
              .withColumn("_seq", F.col("customer_id").cast("long") + seq_off)
              .withColumn("_event_ts", F.to_timestamp(F.lit(ts))))


c1 = cust(spark.range(1, C + 1).select(F.col("id").cast("int").alias("customer_id")), 0, "2026-11-01 00:00:00") \
    .withColumn("city", F.lit("Leeds")).withColumn("_op", F.lit("c")).cache()
_, t_c1 = timed(lambda: merge_scd2(spark, c1, "customers", ["customer_id"], TRACK))
changed = c1.filter(F.col("customer_id") % 20 == 0).withColumn("city", F.lit("London")) \
    .withColumn("_seq", F.col("_seq") + 10_000_000).withColumn("_op", F.lit("u")) \
    .withColumn("_event_ts", F.to_timestamp(F.lit("2026-11-15 00:00:00"))).cache()
vc1 = table_version("customers")
_, t_c2 = timed(lambda: merge_scd2(spark, changed, "customers", ["customer_id"], TRACK))
m_c2 = merge_metrics_since("customers", vc1)
before_replay = spark.table("customers").count()
vc2 = table_version("customers")
_, t_c3 = timed(lambda: merge_scd2(spark, changed, "customers", ["customer_id"], TRACK))
after_replay = spark.table("customers").count()
multi_current = spark.table("customers").filter("is_current").groupBy("customer_id").count().filter("count > 1").count()
R["scd2"] = {"customers": C, "initial_s": t_c1, "changed": changed.count(), "change_s": t_c2,
             "versions_closed": m_c2["numTargetRowsUpdated"], "versions_inserted": m_c2["numTargetRowsInserted"],
             "replay_s": t_c3, "replay_rows_added": after_replay - before_replay,
             "replay_rows_changed": rows_changed_since("customers", vc2),
             "keys_with_multiple_current": multi_current, "total_rows": after_replay}
assert R["scd2"]["replay_rows_added"] == 0 and R["scd2"]["replay_rows_changed"] == 0 and multi_current == 0, R["scd2"]

print(json.dumps(R, indent=2))
if args.out:
    with open(args.out, "w") as f:
        json.dump(R, f, indent=2)
spark.stop()
shutil.rmtree(wh, ignore_errors=True)
