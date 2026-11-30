import logging
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka_common import build_producer, delivery_report, to_json

log = logging.getLogger("clickstream")
EVENTS_PER_SEC = int(os.environ.get("EVENTS_PER_SEC", "20"))
FUNNEL = ["page_view", "page_view", "page_view", "add_to_cart", "checkout", "purchase"]

producer = build_producer("clickstream-producer")
cb = delivery_report(log)
sessions = {}
recent = []


def new_event() -> dict:
    if len(sessions) < 200 or random.random() < 0.05:
        sessions[str(uuid.uuid4())] = random.randint(1, 2000)
    session_id = random.choice(list(sessions))
    ts = datetime.now(timezone.utc)
    if random.random() < 0.05:
        ts -= timedelta(minutes=random.randint(5, 30))
    return {
        "event_id": str(uuid.uuid4()),
        "session_id": session_id,
        "customer_id": sessions[session_id],
        "event_type": random.choice(FUNNEL),
        "product_id": random.randint(1, 500),
        "price": round(random.uniform(5, 500), 2),
        "device": random.choice(["ios", "android", "web"]),
        "event_ts": ts.isoformat(),
    }


def main():
    log.info("starting clickstream producer at %s events/sec", EVENTS_PER_SEC)
    sent = 0
    while True:
        for _ in range(EVENTS_PER_SEC):
            r = random.random()
            if r < 0.01:
                key, value = "bad", '{"event_id": "broken", "event_ts": '
            elif r < 0.04 and recent:
                evt = random.choice(recent)
                key, value = evt["session_id"], to_json(evt)
            else:
                evt = new_event()
                recent.append(evt)
                del recent[:-500]
                key, value = evt["session_id"], to_json(evt)
            producer.produce("clickstream", key=key, value=value, on_delivery=cb)
            sent += 1
        producer.poll(0)
        if sent % 1000 < EVENTS_PER_SEC:
            log.info("sent=%s", sent)
        time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    finally:
        producer.flush(15)
