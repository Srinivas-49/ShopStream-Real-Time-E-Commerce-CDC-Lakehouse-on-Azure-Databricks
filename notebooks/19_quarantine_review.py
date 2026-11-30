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
Q = f"{OPS}.quarantine"

# COMMAND ----------

display(spark.sql(f"""
  SELECT source, explode(failed_rules) AS rule, count(*) AS rows, max(quarantined_at) AS last_seen
  FROM {Q} WHERE NOT reprocessed GROUP BY ALL ORDER BY rows DESC"""))

# COMMAND ----------

display(spark.sql(f"""SELECT payload, quarantined_at FROM {Q}
                      WHERE source = 'silver.reviews' AND array_contains(failed_rules, 'no_rescued_data')
                      LIMIT 20"""))

# COMMAND ----------

REVIEW_SCHEMA = ("review_id BIGINT, product_id INT, customer_id INT, rating INT, review_text STRING, "
                 "created_at STRING, updated_at STRING, _rescued_data STRING")
to_fix = (spark.table(Q)
          .filter("source = 'silver.reviews' AND NOT reprocessed AND array_contains(failed_rules, 'updated_at_parsed')")
          .select("payload", F.from_json("payload", REVIEW_SCHEMA).alias("r")).select("payload", "r.*")
          .withColumn("original_updated_at", F.get_json_object("_rescued_data", "$.updated_at"))
          .withColumn("updated_at", F.coalesce(F.to_timestamp("updated_at"),
                                               F.to_timestamp("original_updated_at", "dd/MM/yyyy HH:mm")))
          .withColumn("created_at", F.to_timestamp("created_at"))
          .filter("updated_at IS NOT NULL AND rating BETWEEN 1 AND 5"))

to_fix.createOrReplaceTempView("fixed_reviews")
spark.sql(f"""
  MERGE INTO {SILVER}.reviews t USING fixed_reviews s ON t.review_id = s.review_id
  WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
       t.rating = s.rating, t.review_text = s.review_text, t.updated_at = s.updated_at,
       t._processed_at = current_timestamp()
  WHEN NOT MATCHED THEN INSERT (review_id, product_id, customer_id, rating, review_text,
                                created_at, updated_at, _processed_at)
       VALUES (s.review_id, s.product_id, s.customer_id, s.rating, s.review_text,
               s.created_at, s.updated_at, current_timestamp())""")

spark.sql(f"""MERGE INTO {Q} t USING (SELECT DISTINCT payload FROM fixed_reviews) s
              ON t.payload = s.payload AND t.source = 'silver.reviews'
              WHEN MATCHED THEN UPDATE SET t.reprocessed = true""")

# COMMAND ----------

spark.sql(f"DELETE FROM {Q} WHERE reprocessed AND quarantined_at < current_timestamp() - INTERVAL 90 DAYS")
