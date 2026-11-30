import json
import os
import random
import uuid
from datetime import datetime, timezone
from typing import Literal, Optional

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from confluent_kafka import Producer
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

DATABASE_URL = os.environ["DATABASE_URL"]
API_KEY = os.environ.get("API_KEY", "dev-secret-key")
CHAOS_429_RATE = float(os.environ.get("CHAOS_429_RATE", "0"))

pool = ConnectionPool(DATABASE_URL, min_size=1, max_size=10, kwargs={"row_factory": dict_row})

kafka_conf = {
    "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
    "enable.idempotence": True,
    "linger.ms": 10,
    "compression.type": "lz4",
}
if os.environ.get("KAFKA_SASL_PASSWORD"):
    kafka_conf.update({"security.protocol": "SASL_SSL", "sasl.mechanism": "PLAIN",
                       "sasl.username": os.environ.get("KAFKA_SASL_USERNAME", "$ConnectionString"),
                       "sasl.password": os.environ["KAFKA_SASL_PASSWORD"]})
producer = Producer(kafka_conf)

app = FastAPI(title="ShopStream API", version="1.0.0")


def require_api_key(x_api_key: str = Header(...)):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="invalid api key")


def chaos():
    if random.random() < CHAOS_429_RATE:
        raise HTTPException(status_code=429, detail="rate limited", headers={"Retry-After": "2"})


class ClickEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    session_id: str
    customer_id: Optional[int] = None
    event_type: Literal["page_view", "add_to_cart", "checkout", "purchase"]
    product_id: Optional[int] = None
    event_ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class ReviewIn(BaseModel):
    product_id: int
    customer_id: int
    rating: int = Field(ge=1, le=5)
    review_text: Optional[str] = None


@app.get("/health")
def health():
    with pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/api/v1/reviews", dependencies=[Depends(require_api_key)])
def list_reviews(
    updated_since: datetime = Query(..., description="watermark: return rows changed after this"),
    cursor_ts: Optional[datetime] = None,
    cursor_id: Optional[int] = None,
    page_size: int = Query(500, le=2000),
):
    chaos()
    sql = """
        SELECT review_id, product_id, customer_id, rating, review_text,
               created_at, updated_at
        FROM reviews
        WHERE updated_at > %(since)s
          AND (%(cts)s::timestamptz IS NULL OR (updated_at, review_id) > (%(cts)s::timestamptz, %(cid)s::bigint))
        ORDER BY updated_at, review_id
        LIMIT %(lim)s
    """
    with pool.connection() as conn:
        rows = conn.execute(sql, {"since": updated_since, "cts": cursor_ts,
                                  "cid": cursor_id or 0, "lim": page_size}).fetchall()
    next_cursor = None
    if len(rows) == page_size:
        last = rows[-1]
        next_cursor = {"cursor_ts": last["updated_at"].isoformat(), "cursor_id": last["review_id"]}
    return {"data": json.loads(json.dumps(rows, default=str)), "next_cursor": next_cursor}


@app.post("/api/v1/reviews", dependencies=[Depends(require_api_key)], status_code=201)
def create_review(r: ReviewIn):
    with pool.connection() as conn:
        row = conn.execute(
            "INSERT INTO reviews (product_id, customer_id, rating, review_text) "
            "VALUES (%s,%s,%s,%s) RETURNING review_id",
            (r.product_id, r.customer_id, r.rating, r.review_text)).fetchone()
    return row


@app.post("/api/v1/events", dependencies=[Depends(require_api_key)], status_code=202)
def ingest_event(e: ClickEvent):
    producer.produce("clickstream", key=e.session_id, value=e.model_dump_json())
    producer.poll(0)
    return {"accepted": e.event_id}


@app.on_event("shutdown")
def shutdown():
    producer.flush(10)
    pool.close()
