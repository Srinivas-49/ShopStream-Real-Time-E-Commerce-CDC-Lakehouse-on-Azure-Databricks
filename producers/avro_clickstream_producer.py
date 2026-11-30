import io
import json
import logging
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone

from fastavro import parse_schema, schemaless_writer

from kafka_common import build_producer, delivery_report

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("clickstream-avro")

CONTRACT_PATH = os.environ.get("CONTRACT_PATH",
                               os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "contracts", "clickstream_event.avsc"))
EVENTS_PER_SEC = int(os.environ.get("EVENTS_PER_SEC", "5"))

with open(CONTRACT_PATH) as f:
    contract_text = f.read()
contract = parse_schema(json.loads(contract_text))

schema_id, schema_version = "local", "2"
if os.environ.get("SCHEMA_REGISTRY_NAMESPACE"):
    from azure.identity import DefaultAzureCredential
    from azure.schemaregistry import SchemaRegistryClient
    registry = SchemaRegistryClient(os.environ["SCHEMA_REGISTRY_NAMESPACE"], DefaultAzureCredential())
    props = registry.register_schema(os.environ.get("SCHEMA_GROUP", "shopstream"),
                                     "com.shopstream.events.ClickEvent", contract_text, "Avro")
    schema_id, schema_version = props.id, str(props.version)
    log.info("schema registered: id=%s version=%s", schema_id, schema_version)

producer = build_producer("clickstream-avro-producer")
cb = delivery_report(log)
headers = [("schema-id", str(schema_id).encode()), ("schema-version", schema_version.encode()),
           ("content-type", b"avro/binary")]


def encode(event: dict) -> bytes:
    buf = io.BytesIO()
    schemaless_writer(buf, contract, event)
    return buf.getvalue()


sent = 0
while True:
    for _ in range(EVENTS_PER_SEC):
        event = {
            "event_id": str(uuid.uuid4()),
            "session_id": str(uuid.uuid4())[:8],
            "customer_id": random.choice([None, random.randint(1, 2000)]),
            "event_type": random.choice(["page_view", "page_view", "add_to_cart", "checkout", "purchase"]),
            "product_id": random.randint(1, 500),
            "price": round(random.uniform(5, 500), 2),
            "device": random.choice(["ios", "android", "web"]),
            "event_ts": datetime.now(timezone.utc),
            "campaign_id": random.choice([None, None, random.randint(1, 60)]),
        }
        payload = encode(event)
        if random.random() < 0.01:
            payload = b"\x00garbage" + payload[:5]
        producer.produce("clickstream_avro", key=event["session_id"], value=payload, headers=headers, on_delivery=cb)
        sent += 1
    producer.poll(0)
    if sent % 500 < EVENTS_PER_SEC:
        log.info("sent=%s", sent)
    time.sleep(1)
