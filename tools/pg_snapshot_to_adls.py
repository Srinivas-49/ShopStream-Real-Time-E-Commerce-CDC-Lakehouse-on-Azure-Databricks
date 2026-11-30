import io
import os
from datetime import datetime, timezone

import pandas as pd
import psycopg
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://shop:shop_pw@localhost:5432/shopdb")
ACCOUNT = os.environ.get("STORAGE_ACCOUNT", "adlsshopstreamdev")
CONTAINER = "lakehouse"
TABLES = ["customers", "products", "orders", "order_items"]

now = datetime.now(timezone.utc)
day = now.strftime("%Y-%m-%d")
stamp = now.strftime("%Y%m%dT%H%M%S")

lake = DataLakeServiceClient(f"https://{ACCOUNT}.dfs.core.windows.net",
                             credential=DefaultAzureCredential())
fs = lake.get_file_system_client(CONTAINER)

with psycopg.connect(DATABASE_URL) as conn:
    for table in TABLES:
        with conn.cursor() as cur:
            cur.execute(f"SELECT * FROM public.{table}")
            columns = [c.name for c in cur.description]
            rows = cur.fetchall()
        df = pd.DataFrame(rows, columns=columns)

        df["_snapshot_at"] = now

        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False)

        path = f"landing/pg_{table}/snapshot_date={day}/{table}_{stamp}.parquet"
        fs.get_file_client(path).upload_data(buffer.getvalue(), overwrite=False)
        print(f"{table}: {len(df)} rows -> {CONTAINER}/{path}")

print("done")
