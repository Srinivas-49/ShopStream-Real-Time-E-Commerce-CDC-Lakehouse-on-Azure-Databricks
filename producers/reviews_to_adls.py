import json
import os
import time
import uuid
from datetime import datetime, timezone

import requests
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient

API_BASE = os.environ.get("API_BASE", "http://localhost:8000")
API_KEY = os.environ.get("API_KEY", "dev-secret-key")
ACCOUNT = os.environ.get("STORAGE_ACCOUNT", "adlsshopstreamdev")
WATERMARK_FILE = os.path.expanduser("~/.shopstream_reviews_watermark")

lake = DataLakeServiceClient(f"https://{ACCOUNT}.dfs.core.windows.net", credential=DefaultAzureCredential())
container = lake.get_file_system_client("lakehouse")

since = open(WATERMARK_FILE).read().strip() if os.path.exists(WATERMARK_FILE) else "1970-01-01T00:00:00+00:00"
run_ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
params = {"updated_since": since, "page_size": 1000}
max_seen, total = since, 0

while True:
    for attempt in range(6):
        r = requests.get(f"{API_BASE}/api/v1/reviews", params=params,
                         headers={"X-API-Key": API_KEY}, timeout=30)
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        r.raise_for_status()
        break
    else:
        raise RuntimeError("API still failing after 6 attempts")
    page = r.json()
    rows = page["data"]

    if rows:
        for row in rows:
            row["_ingest_run_ts"] = run_ts
        path = (f"landing/reviews/ingest_date={run_ts[:10]}/"
                f"reviews_{run_ts.replace(':', '')}_{uuid.uuid4().hex[:8]}.json")
        container.get_file_client(path).upload_data("\n".join(json.dumps(x) for x in rows), overwrite=False)
        total += len(rows)
        max_seen = max(max_seen, max(x["updated_at"] for x in rows))
    if not page["next_cursor"]:
        break
    params.update(page["next_cursor"])

with open(WATERMARK_FILE, "w") as f:
    f.write(max_seen)
print(f"uploaded {total} reviews, new watermark {max_seen}")
