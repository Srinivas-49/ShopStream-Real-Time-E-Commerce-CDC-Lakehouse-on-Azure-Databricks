import json
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F

WAREHOUSE = os.path.expanduser("~/.shopstream_jdbc_demo")
builder = (SparkSession.builder.master("local[4]").appName("jdbc-demo")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config("spark.sql.warehouse.dir", WAREHOUSE)
           .config("spark.sql.shuffle.partitions", "4"))
spark = configure_spark_with_delta_pip(builder, extra_packages=["org.postgresql:postgresql:42.7.4"]).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

JDBC_URL = "jdbc:postgresql://localhost:5432/shopdb"
PROPS = {"user": "shop", "password": os.environ.get("POSTGRES_PASSWORD", "shop_pw"), "driver": "org.postgresql.Driver"}
TARGET = "bronze_pg_orders"
WATERMARK_FILE = os.path.join(WAREHOUSE, "watermark.json")
os.makedirs(WAREHOUSE, exist_ok=True)

old_wm = json.load(open(WATERMARK_FILE))["order_id"] if os.path.exists(WATERMARK_FILE) else 0

new_wm = (spark.read.format("jdbc").option("url", JDBC_URL).options(**PROPS)
          .option("query", "SELECT COALESCE(MAX(order_id), 0) AS v FROM orders").load().first()["v"])
print(f"window: order_id in ({old_wm}, {new_wm}]")

if new_wm > old_wm:
    orders = (spark.read.format("jdbc").option("url", JDBC_URL).options(**PROPS)
              .option("dbtable", f"(SELECT * FROM orders WHERE order_id > {old_wm} AND order_id <= {new_wm}) AS src")
              .option("partitionColumn", "order_id")
              .option("lowerBound", old_wm + 1)
              .option("upperBound", new_wm + 1)
              .option("numPartitions", 4)
              .option("fetchsize", 5000)
              .load()
              .withColumn("_extracted_at", F.current_timestamp()))
    print("Spark partitions used for the read:", orders.rdd.getNumPartitions())

    (orders.write.format("delta").mode("append")
           .option("txnAppId", "pg_orders").option("txnVersion", int(new_wm))
           .saveAsTable(TARGET))

    json.dump({"order_id": int(new_wm)}, open(WATERMARK_FILE, "w"))
else:
    print("nothing new since last run")

print(spark.sql(f"SELECT count(*) AS rows, max(order_id) AS max_id, count(DISTINCT order_id) AS distinct_ids "
                f"FROM {TARGET}").first() if spark.catalog.tableExists(TARGET) else "no table yet")
spark.stop()
