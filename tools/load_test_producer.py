import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

parser = argparse.ArgumentParser()
parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"))
parser.add_argument("--topic", default="clickstream")
parser.add_argument("--events", type=int, default=120000)
parser.add_argument("--rate", type=int, default=2000, help="target events per second, 0 = unlimited")
args = parser.parse_args()

producer = Producer({
    "bootstrap.servers": args.bootstrap,
    "enable.idempotence": True,
    "acks": "all",
    "linger.ms": 20,
    "batch.size": 262144,
    "compression.type": "lz4",
    "queue.buffering.max.messages": 500000,
})

latencies_ms, failures, sent_bytes = [], 0, 0


def on_delivery(err, msg, start=None):
    global failures
    if err is not None:
        failures += 1
    else:
        latencies_ms.append((time.perf_counter() - start) * 1000)


print(f"sending {args.events:,} events to {args.topic} at {'max' if args.rate == 0 else args.rate} events/s ...")
t0 = time.perf_counter()
for i in range(args.events):
    event = {"event_id": str(uuid.uuid4()), "session_id": f"s{random.randint(1, 5000)}",
             "customer_id": random.randint(1, 2000), "event_type": random.choice(["page_view", "add_to_cart", "purchase"]),
             "product_id": random.randint(1, 500), "price": round(random.uniform(5, 500), 2),
             "device": "loadtest", "event_ts": datetime.now(timezone.utc).isoformat()}
    payload = json.dumps(event).encode()
    sent_bytes += len(payload)
    start = time.perf_counter()
    while True:
        try:
            producer.produce(args.topic, key=event["session_id"], value=payload,
                             on_delivery=lambda err, msg, s=start: on_delivery(err, msg, s))
            break
        except BufferError:
            producer.poll(0.05)
    producer.poll(0)
    if args.rate and i % 1000 == 999:
        expected = (i + 1) / args.rate
        elapsed = time.perf_counter() - t0
        if expected > elapsed:
            time.sleep(expected - elapsed)
producer.flush(60)
seconds = time.perf_counter() - t0

latencies_ms.sort()
pct = lambda p: round(latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * p))], 1) if latencies_ms else None
result = {
    "events": args.events, "seconds": round(seconds, 1),
    "events_per_second": round(args.events / seconds), "mb_per_second": round(sent_bytes / seconds / 1e6, 2),
    "ack_latency_ms_p50": pct(0.50), "ack_latency_ms_p95": pct(0.95), "ack_latency_ms_p99": pct(0.99),
    "failed": failures, "target_rate": args.rate, "measured_at": datetime.now(timezone.utc).isoformat(),
}
print(json.dumps(result, indent=2))
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "load_test_results.json"), "a") as f:
    f.write(json.dumps(result) + "\n")
