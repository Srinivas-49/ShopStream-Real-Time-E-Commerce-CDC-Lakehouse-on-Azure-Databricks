# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F
from shopstream.dq import Rule, quarantine_bad_rows
from datetime import datetime, timezone
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.text("env", "dev")
CATALOG = f"shopstream_{dbutils.widgets.get('env')}"
BRONZE, SILVER, GOLD, OPS = (f"{CATALOG}.{schema}" for schema in ("bronze", "silver", "gold", "ops"))
CHECKPOINTS = f"/Volumes/{CATALOG}/ops/checkpoints"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCHEMAS = f"/Volumes/{CATALOG}/ops/schemas"
ensure_ops_tables(spark, OPS)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.reviews (
  review_id BIGINT, product_id INT, customer_id INT, rating INT, review_text STRING,
  created_at TIMESTAMP, updated_at TIMESTAMP, _processed_at TIMESTAMP)
  CLUSTER BY (product_id)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.fx_rates (
  rate_date DATE, currency STRING, usd_rate DOUBLE, _processed_at TIMESTAMP)""")

REVIEW_RULES = [
    Rule("review_id_not_null", "review_id IS NOT NULL"),
    Rule("rating_1_to_5", "rating BETWEEN 1 AND 5"),
    Rule("updated_at_parsed", "updated_at IS NOT NULL"),
    Rule("no_rescued_data", "_rescued_data IS NULL"),
]
FX_RULES = [
    Rule("currency_3_letters", "length(currency) = 3"),
    Rule("rate_positive", "rate > 0"),
    Rule("as_of_present", "as_of_unix IS NOT NULL"),
]

# COMMAND ----------

def upsert_reviews(batch_df, batch_id):
    started_at = datetime.now(timezone.utc)
    m = {}
    try:
        clean = (batch_df
                 .select("review_id", "product_id", "customer_id", "rating",
                         F.trim("review_text").alias("review_text"),
                         F.col("created_at").cast("timestamp"), F.col("updated_at").cast("timestamp"),
                         "_rescued_data"))
        valid = quarantine_bad_rows(spark, clean, REVIEW_RULES, OPS, "silver.reviews", batch_id)
        valid = valid.drop("_rescued_data", "_dq_warnings")
        valid.createOrReplaceTempView("new_reviews")
        session = batch_df.sparkSession
        session.sql("""CREATE OR REPLACE TEMP VIEW latest_reviews AS
                     SELECT * FROM new_reviews
                     QUALIFY row_number() OVER (PARTITION BY review_id ORDER BY updated_at DESC) = 1""")
        session.sql(f"""
          MERGE INTO {SILVER}.reviews t USING latest_reviews s ON t.review_id = s.review_id
          WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
               t.rating = s.rating, t.review_text = s.review_text,
               t.updated_at = s.updated_at, t._processed_at = current_timestamp()
          WHEN NOT MATCHED THEN INSERT (review_id, product_id, customer_id, rating, review_text,
                                        created_at, updated_at, _processed_at)
               VALUES (s.review_id, s.product_id, s.customer_id, s.rating, s.review_text,
                       s.created_at, s.updated_at, current_timestamp())""")
        m["rows_in"] = clean.count()
        log_run(spark, OPS, "silver", "reviews", "SUCCESS", started_at, batch_id=batch_id,
                rows_in=m.get("rows_in"), rows_out=m.get("rows_out"), details=m.get("details"))
    except Exception as e:
        log_run(spark, OPS, "silver", "reviews", "FAILED", started_at, batch_id=batch_id, error=e)
        raise

(spark.readStream.table(f"{BRONZE}.reviews")
 .writeStream.foreachBatch(upsert_reviews)
 .option("checkpointLocation", f"{CHECKPOINTS}/silver_reviews")
 .trigger(availableNow=True).start().awaitTermination())

# COMMAND ----------

def upsert_fx(batch_df, batch_id):
    valid = quarantine_bad_rows(spark, batch_df, FX_RULES, OPS, "silver.fx_rates", batch_id)
    valid.createOrReplaceTempView("new_fx")
    batch_df.sparkSession.sql(f"""
      MERGE INTO {SILVER}.fx_rates t
      USING (SELECT to_date(from_unixtime(as_of_unix)) AS rate_date, currency, rate AS usd_rate
             FROM new_fx
             QUALIFY row_number() OVER (PARTITION BY to_date(from_unixtime(as_of_unix)), currency
                                        ORDER BY _ingested_at DESC) = 1) s
      ON t.rate_date = s.rate_date AND t.currency = s.currency
      WHEN MATCHED THEN UPDATE SET t.usd_rate = s.usd_rate, t._processed_at = current_timestamp()
      WHEN NOT MATCHED THEN INSERT (rate_date, currency, usd_rate, _processed_at)
           VALUES (s.rate_date, s.currency, s.usd_rate, current_timestamp())""")

(spark.readStream.table(f"{BRONZE}.fx_rates")
 .writeStream.foreachBatch(upsert_fx)
 .option("checkpointLocation", f"{CHECKPOINTS}/silver_fx")
 .trigger(availableNow=True).start().awaitTermination())
