# Databricks notebook source
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import requests

sys.path.append(os.path.abspath("../src"))
from shopstream.ops import ensure_ops_tables, log_run

dbutils.widgets.text("env", "dev")
ENV = dbutils.widgets.get("env")
CATALOG = f"shopstream_{ENV}"
OPS = f"{CATALOG}.ops"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
SCOPE = "shopstream-kv"
ensure_ops_tables(spark, OPS)

dbutils.widgets.text("api_base_url", "")
API_BASE = dbutils.widgets.get("api_base_url").rstrip("/") or dbutils.secrets.get(SCOPE, "shop-api-base-url")
API_KEY = dbutils.secrets.get(SCOPE, "shop-api-key")
RUN_TS = datetime.now(timezone.utc).isoformat(timespec="seconds")
DAY = RUN_TS[:10]

# COMMAND ----------

started_at = datetime.now(timezone.utc)

found = spark.sql(f"SELECT watermark_value FROM {OPS}.watermarks WHERE source = 'api_reviews'").collect()
since = found[0][0] if found else "1970-01-01T00:00:00+00:00"

params = {"updated_since": since, "page_size": 1000}
total_rows, files_written, max_seen = 0, 0, since

try:
    while True:
        for attempt in range(6):
            response = requests.get(f"{API_BASE}/api/v1/reviews", params=params,
                                    headers={"X-API-Key": API_KEY}, timeout=30)
            if response.status_code == 429 or response.status_code >= 500:
                wait_seconds = 2 ** attempt
                print(f"HTTP {response.status_code}, retry in {wait_seconds}s")
                time.sleep(wait_seconds)
                continue
            response.raise_for_status()
            break
        else:
            raise RuntimeError("reviews API still failing after 6 attempts")

        page = response.json()
        rows = page["data"]

        if rows:
            for row in rows:
                row["_ingest_run_ts"] = RUN_TS
            path = f"{LANDING}/reviews/ingest_date={DAY}/reviews_{RUN_TS.replace(':', '')}_{uuid.uuid4().hex[:8]}.json"
            dbutils.fs.put(path, "\n".join(json.dumps(r) for r in rows), overwrite=False)
            files_written += 1
            total_rows += len(rows)
            max_seen = max(max_seen, max(r["updated_at"] for r in rows))

        if not page["next_cursor"]:
            break
        params.update(page["next_cursor"])

    spark.sql(f"""
        MERGE INTO {OPS}.watermarks t
        USING (SELECT 'api_reviews' AS source, '{max_seen}' AS watermark_value) s
        ON t.source = s.source
        WHEN MATCHED THEN UPDATE SET t.watermark_value = s.watermark_value, t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (source, watermark_value, updated_at)
                              VALUES (s.source, s.watermark_value, current_timestamp())""")
    log_run(spark, OPS, "bronze", "api_reviews", "SUCCESS", started_at, rows_in=total_rows,
            details={"files": files_written, "watermark": max_seen})
    print(f"reviews: {total_rows} rows in {files_written} files, watermark {max_seen}")
except Exception as e:
    log_run(spark, OPS, "bronze", "api_reviews", "FAILED", started_at, error=e)
    raise

# COMMAND ----------

started_at = datetime.now(timezone.utc)
try:
    for attempt in range(6):
        response = requests.get("https://open.er-api.com/v6/latest/USD", timeout=30)
        if response.status_code == 429 or response.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        response.raise_for_status()
        break
    else:
        raise RuntimeError("FX API still failing after 6 attempts")
    fx = response.json()
    if fx.get("result") != "success":
        raise ValueError(f"FX API returned {fx.get('result')}")

    records = [{"base": fx["base_code"], "currency": currency, "rate": float(rate),
                "as_of_unix": fx["time_last_update_unix"], "_ingest_run_ts": RUN_TS}
               for currency, rate in fx["rates"].items()]

    path = f"{LANDING}/fx_rates/ingest_date={DAY}/fx_{RUN_TS.replace(':', '')}_{uuid.uuid4().hex[:8]}.json"
    dbutils.fs.put(path, "\n".join(json.dumps(r) for r in records), overwrite=False)
    log_run(spark, OPS, "bronze", "api_fx_rates", "SUCCESS", started_at, rows_in=len(records))
except Exception as e:
    log_run(spark, OPS, "bronze", "api_fx_rates", "FAILED", started_at, error=e)
    raise
