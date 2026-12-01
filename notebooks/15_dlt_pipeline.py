# Databricks notebook source
import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("shopstream.catalog", "shopstream_dev")
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCOPE = spark.conf.get("shopstream.secret_scope", "shopstream-kv")
KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": dbutils.secrets.get(SCOPE, "kafka-bootstrap"),
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": dbutils.secrets.get(SCOPE, "kafka-sasl-jaas"),
    "failOnDataLoss": "false",
}

# COMMAND ----------

@dlt.table(name="dlt_bronze_clickstream", comment="Raw clickstream from Kafka",
           table_properties={"quality": "bronze"})
def bronze_clickstream():
    return (spark.readStream.format("kafka")
            .options(**KAFKA_OPTIONS)
            .option("subscribe", "clickstream")
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 50000)
            .load()
            .select(F.col("key").cast("string"), F.col("value").cast("string"),
                    "partition", "offset", F.col("timestamp").alias("kafka_ts")))

@dlt.table(name="dlt_bronze_cdc", comment="Debezium CDC events for all tables")
def bronze_cdc():
    return (spark.readStream.format("kafka")
            .options(**KAFKA_OPTIONS)
            .option("subscribePattern", r"cdc\.public\..*")
            .option("startingOffsets", "earliest")
            .load()
            .select("topic", F.col("value").cast("string").alias("value")))

@dlt.table(name="dlt_bronze_reviews", comment="Review files via Auto Loader")
def bronze_reviews():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .load(f"{LANDING}/reviews")
            .withColumn("_source_file", F.col("_metadata.file_path")))

# COMMAND ----------

CLICK_SCHEMA = ("event_id STRING, session_id STRING, customer_id INT, event_type STRING, "
                "product_id INT, price DOUBLE, device STRING, event_ts TIMESTAMP")

@dlt.table(name="dlt_silver_clickstream", comment="Parsed, validated, de-duplicated clicks")
@dlt.expect("customer_known", "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_event_id", "event_id IS NOT NULL")
@dlt.expect_or_drop("valid_event_type",
                    "event_type IN ('page_view','add_to_cart','checkout','purchase')")
@dlt.expect_or_drop("not_in_future", "event_ts <= current_timestamp() + INTERVAL 5 MINUTES")
def silver_clickstream():
    return (dlt.read_stream("dlt_bronze_clickstream")
            .select(F.from_json("value", CLICK_SCHEMA).alias("j")).select("j.*")
            .withWatermark("event_ts", "30 minutes")
            .dropDuplicatesWithinWatermark(["event_id"]))

@dlt.table(name="dlt_silver_clickstream_quarantine")
def silver_clickstream_quarantine():
    return (dlt.read_stream("dlt_bronze_clickstream")
            .select("value", F.from_json("value", CLICK_SCHEMA).alias("j"))
            .filter("j.event_id IS NULL OR j.event_type NOT IN "
                    "('page_view','add_to_cart','checkout','purchase') OR j.event_type IS NULL"))

# COMMAND ----------

def cdc_view(table_name, schema):
    @dlt.view(name=f"v_cdc_{table_name}")
    def _v():
        env = f"STRUCT<before: STRUCT<{schema}>, after: STRUCT<{schema}>, op: STRING, " \
              f"source: STRUCT<lsn: BIGINT, ts_ms: BIGINT>>"
        e = (dlt.read_stream("dlt_bronze_cdc")
             .filter(F.col("topic") == f"cdc.public.{table_name}")
             .select(F.from_json("value", env).alias("e")))
        cols = [c.split(":")[0].strip() for c in schema.split(",")]
        return e.select(*[F.coalesce(F.col(f"e.after.{c}"), F.col(f"e.before.{c}")).alias(c) for c in cols],
                        F.col("e.op").alias("op"), F.col("e.source.lsn").alias("lsn"))

cdc_view("customers", "customer_id: INT, first_name: STRING, last_name: STRING, email: STRING, "
                      "phone: STRING, city: STRING, country: STRING, segment: STRING")
cdc_view("orders", "order_id: BIGINT, customer_id: INT, status: STRING, currency: STRING, "
                   "order_ts: STRING, updated_at: STRING")

dlt.create_streaming_table("dlt_silver_customers_scd2")
dlt.apply_changes(
    target="dlt_silver_customers_scd2",
    source="v_cdc_customers",
    keys=["customer_id"],
    sequence_by=F.col("lsn"),
    apply_as_deletes=F.expr("op = 'd'"),
    except_column_list=["op", "lsn"],
    stored_as_scd_type=2,
    track_history_column_list=["city", "country", "segment"],
)

dlt.create_streaming_table("dlt_silver_orders",
                           expect_all_or_drop={"valid_status": "status IS NOT NULL"})
dlt.apply_changes(
    target="dlt_silver_orders", source="v_cdc_orders", keys=["order_id"],
    sequence_by=F.col("lsn"), apply_as_deletes=F.expr("op = 'd'"),
    except_column_list=["op", "lsn"], stored_as_scd_type=1,
)

# COMMAND ----------

@dlt.table(name="dlt_gold_clicks_5min", comment="5-minute tumbling window metrics")
def gold_clicks_5min():
    return (dlt.read_stream("dlt_silver_clickstream")
            .withWatermark("event_ts", "10 minutes")
            .groupBy(F.window("event_ts", "5 minutes"), "event_type")
            .agg(F.count("*").alias("events"),
                 F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))).alias("revenue")))

@dlt.table(name="dlt_gold_orders_by_city", comment="Materialized view: orders by current customer city")
@dlt.expect_or_fail("non_negative_orders", "orders >= 0")
def gold_orders_by_city():
    orders = dlt.read("dlt_silver_orders")
    customers = dlt.read("dlt_silver_customers_scd2").filter("__END_AT IS NULL")
    return (orders.join(customers, "customer_id")
            .groupBy("city", "status").agg(F.count("*").alias("orders")))
