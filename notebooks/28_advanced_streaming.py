# Databricks notebook source
import os
import sys

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
SILVER, GOLD, OPS = f"{CATALOG}.silver", f"{CATALOG}.gold", f"{CATALOG}.ops"
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"

spark.conf.set("spark.sql.streaming.stateStore.providerClass",
               "com.databricks.sql.streaming.state.RocksDBStateStoreProvider")

def run_once(df, name, mode="append"):
    checkpoint = f"{CHECKPOINTS}/adv_{name}"

    def start():
        query = (df.writeStream.outputMode(mode)
                 .option("checkpointLocation", checkpoint)
                 .trigger(availableNow=True)
                 .toTable(f"{GOLD}.{name}"))
        query.awaitTermination()
        return query

    if not spark.catalog.tableExists(f"{GOLD}.{name}"):
        dbutils.fs.rm(checkpoint, True)
    try:
        return start()
    except Exception as e:
        if "DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE" not in str(e):
            raise
        print(f"{name}: a source table was rebuilt - recomputing from scratch")
        dbutils.fs.rm(checkpoint, True)
        spark.sql(f"DROP TABLE IF EXISTS {GOLD}.{name}")
        return start()

# COMMAND ----------

clicks = spark.readStream.option("skipChangeCommits", "true").table(f"{SILVER}.clickstream")
products = spark.table(f"{GOLD}.dim_product").filter("is_current AND product_sk <> -1") \
                .select("product_id", "category", "list_price")

enriched = (clicks.join(F.broadcast(products), "product_id", "left")
                  .select("event_id", "event_ts", "event_type", "customer_id", "product_id",
                          F.coalesce("category", F.lit("Unknown")).alias("category"), "price"))
run_once(enriched, "clicks_enriched")

# COMMAND ----------

spark.conf.set("spark.sql.streaming.multipleWatermarkPolicy", "min")

purchase_clicks = (spark.readStream.option("skipChangeCommits", "true").table(f"{SILVER}.clickstream")
                   .filter("event_type = 'purchase' AND customer_id IS NOT NULL")
                   .select("event_id", F.col("customer_id").alias("click_customer"), "event_ts")
                   .withWatermark("event_ts", "10 minutes"))

new_orders = (spark.readStream.option("readChangeFeed", "true").table(f"{SILVER}.orders")
              .filter("_change_type = 'insert'")
              .select("order_id", F.col("customer_id").alias("order_customer"), "order_ts")
              .withWatermark("order_ts", "10 minutes"))

attributed = purchase_clicks.join(
    new_orders,
    F.expr("""click_customer = order_customer
              AND order_ts BETWEEN event_ts AND event_ts + INTERVAL 30 MINUTES"""),
    "inner")
run_once(attributed.select("event_id", "order_id", "click_customer", "event_ts", "order_ts",
                           (F.unix_timestamp("order_ts") - F.unix_timestamp("event_ts")).alias("seconds_to_order")),
         "purchase_attribution")

# COMMAND ----------

unmatched = purchase_clicks.join(
    new_orders,
    F.expr("click_customer = order_customer AND order_ts BETWEEN event_ts AND event_ts + INTERVAL 30 MINUTES"),
    "leftOuter")
run_once(unmatched.filter("order_id IS NULL").select("event_id", "click_customer", "event_ts"),
         "purchase_clicks_without_order")

# COMMAND ----------

def detect_abandoned_cart(key, events, state):
    session_id = key[0]

    if state.hasTimedOut:
        had_cart, had_purchase, customer_id, last_ts = state.get
        state.remove()
        if had_cart and not had_purchase:
            yield pd.DataFrame({"session_id": [session_id], "customer_id": [customer_id],
                                "last_event_ms": [last_ts]})
        return

    had_cart, had_purchase, customer_id, last_ts = state.get if state.exists else (False, False, None, 0)
    for batch in events:
        if (batch["event_type"] == "add_to_cart").any():
            had_cart = True
        if (batch["event_type"] == "purchase").any():
            had_purchase = True
        known_ids = batch["customer_id"].dropna()
        if customer_id is None and len(known_ids) > 0:
            customer_id = int(known_ids.iloc[0])
        last_ts = max(last_ts, int(batch["event_ms"].max()))
    state.update((had_cart, had_purchase, customer_id, last_ts))
    state.setTimeoutTimestamp(last_ts + 30 * 60 * 1000)

sessions = (spark.readStream.option("skipChangeCommits", "true").table(f"{SILVER}.clickstream")
            .select("session_id", "customer_id", "event_type", "event_ts",
                    (F.unix_timestamp("event_ts") * 1000).alias("event_ms"))
            .withWatermark("event_ts", "10 minutes"))

abandoned = sessions.groupBy("session_id").applyInPandasWithState(
    detect_abandoned_cart,
    outputStructType="session_id STRING, customer_id INT, last_event_ms LONG",
    stateStructType="had_cart BOOLEAN, had_purchase BOOLEAN, customer_id INT, last_ts LONG",
    outputMode="append",
    timeoutConf=GroupStateTimeout.EventTimeTimeout)
run_once(abandoned.withColumn("last_event_at", (F.col("last_event_ms") / 1000).cast("timestamp")),
         "abandoned_carts")

# COMMAND ----------

late = (spark.readStream.option("skipChangeCommits", "true").table(f"{SILVER}.clickstream")
        .withColumn("lateness_minutes", (F.unix_timestamp("_processed_at") - F.unix_timestamp("event_ts")) / 60)
        .filter("lateness_minutes > 10")
        .select("event_id", "event_ts", "_processed_at", "lateness_minutes", "event_type", "device", "price"))
(late.writeStream.option("checkpointLocation", f"{CHECKPOINTS}/adv_late_events")
     .trigger(availableNow=True).toTable(f"{OPS}.late_events").awaitTermination())

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW corrected_windows AS
    WITH affected AS (
        SELECT DISTINCT window(event_ts, '5 minutes').start AS window_start FROM {OPS}.late_events
        WHERE _processed_at > current_timestamp() - INTERVAL 2 DAYS)
    SELECT w.window.start AS window_start, w.window.end AS window_end, w.event_type, w.device,
           count(*) AS events, approx_count_distinct(w.session_id) AS sessions,
           coalesce(sum(CASE WHEN w.event_type = 'purchase' THEN w.price END), 0) AS revenue
    FROM (SELECT *, window(event_ts, '5 minutes') AS window FROM {SILVER}.clickstream) w
    JOIN affected a ON w.window.start = a.window_start
    GROUP BY ALL""")
if spark.catalog.tableExists(f"{GOLD}.clicks_5min"):
    spark.sql(f"""
        MERGE INTO {GOLD}.clicks_5min t USING corrected_windows s
        ON t.window_start = s.window_start AND t.event_type = s.event_type AND t.device = s.device
        WHEN MATCHED THEN UPDATE SET t.events = s.events, t.sessions = s.sessions, t.revenue = s.revenue
        WHEN NOT MATCHED THEN INSERT *""")
    print("late windows corrected:", spark.table("corrected_windows").select("window_start").distinct().count())

# COMMAND ----------

spark.conf.set("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")

q = run_once(sessions.groupBy(F.window("event_ts", "5 minutes"), "event_type").count(), "state_demo_counts")
for p in q.recentProgress:
    for op in p.get("stateOperators", []):
        print(f"batch {p['batchId']}: operator={op['operatorName']} rows_in_state={op['numRowsTotal']} "
              f"updated={op['numRowsUpdated']} dropped_by_watermark={op.get('numRowsDroppedByWatermark', 0)} "
              f"memory_used_bytes={op['memoryUsedBytes']}")
        rocksdb = {k: v for k, v in op.get("customMetrics", {}).items() if k.startswith("rocksdb")}
        if rocksdb:
            print("   rocksdb metrics:", dict(list(rocksdb.items())[:6]))

# COMMAND ----------

SCOPE = "shopstream-kv"
JDBC_URL = (f"jdbc:sqlserver://{dbutils.secrets.get(SCOPE, 'azsql-host')}:1433;database=sql-shopstream-{dbutils.widgets.get('env')};"
            "encrypt=true;trustServerCertificate=false;loginTimeout=60;")
USER, PASSWORD = dbutils.secrets.get(SCOPE, "azsql-user"), dbutils.secrets.get(SCOPE, "azsql-password")
QUERY_NAME = "live_kpis"

def write_batch_exactly_once(batch_df, batch_id):
    rows = batch_df.collect()
    conn = spark._sc._jvm.java.sql.DriverManager.getConnection(JDBC_URL, USER, PASSWORD)
    try:
        conn.setAutoCommit(False)
        stmt = conn.createStatement()
        stmt.execute("""IF OBJECT_ID('dbo.sink_batches') IS NULL
                        CREATE TABLE dbo.sink_batches (query_name NVARCHAR(50), batch_id BIGINT,
                            written_at DATETIME2 DEFAULT SYSUTCDATETIME(), PRIMARY KEY (query_name, batch_id));
                        IF OBJECT_ID('dbo.live_kpis') IS NULL
                        CREATE TABLE dbo.live_kpis (window_start DATETIME2, event_type NVARCHAR(20), events BIGINT,
                            PRIMARY KEY (window_start, event_type));""")
        check = conn.prepareStatement("SELECT 1 FROM dbo.sink_batches WHERE query_name = ? AND batch_id = ?")
        check.setString(1, QUERY_NAME)
        check.setLong(2, batch_id)
        if check.executeQuery().next():
            conn.rollback()
            print(f"batch {batch_id} already written - skipped (this is the exactly-once part)")
            return
        upsert = conn.prepareStatement("""
            MERGE dbo.live_kpis AS t USING (SELECT ? AS window_start, ? AS event_type, ? AS events) AS s
            ON t.window_start = s.window_start AND t.event_type = s.event_type
            WHEN MATCHED THEN UPDATE SET events = s.events
            WHEN NOT MATCHED THEN INSERT (window_start, event_type, events) VALUES (s.window_start, s.event_type, s.events);""")
        for r in rows:
            upsert.setTimestamp(1, spark._sc._jvm.java.sql.Timestamp.valueOf(str(r.window_start)))
            upsert.setString(2, r.event_type)
            upsert.setLong(3, r.events)
            upsert.addBatch()
        upsert.executeBatch()
        mark = conn.prepareStatement("INSERT INTO dbo.sink_batches (query_name, batch_id) VALUES (?, ?)")
        mark.setString(1, QUERY_NAME)
        mark.setLong(2, batch_id)
        mark.executeUpdate()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

kpis = (spark.readStream.option("skipChangeCommits", "true").table(f"{SILVER}.clickstream").withWatermark("event_ts", "10 minutes")
        .groupBy(F.window("event_ts", "5 minutes").start.alias("window_start"), "event_type")
        .agg(F.count("*").alias("events")))
(kpis.writeStream.outputMode("update").foreachBatch(write_batch_exactly_once)
     .option("checkpointLocation", f"{CHECKPOINTS}/adv_live_kpis_azsql")
     .trigger(availableNow=True).start().awaitTermination())
