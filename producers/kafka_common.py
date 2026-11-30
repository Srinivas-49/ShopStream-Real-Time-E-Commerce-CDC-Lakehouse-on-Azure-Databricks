import json
import logging
import os
import sys

from confluent_kafka import Producer

logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)


def build_producer(client_id: str) -> Producer:
    conf = {
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
        "client.id": client_id,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 10,
        "delivery.timeout.ms": 120000,
        "linger.ms": 20,
        "batch.size": 65536,
        "compression.type": "lz4",
    }
    if os.environ.get("KAFKA_SASL_PASSWORD"):
        conf.update({
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "PLAIN",
            "sasl.username": os.environ.get("KAFKA_SASL_USERNAME", "$ConnectionString"),
            "sasl.password": os.environ["KAFKA_SASL_PASSWORD"],
        })
    return Producer(conf)


def delivery_report(log: logging.Logger):
    def _cb(err, msg):
        if err is not None:
            log.error("delivery failed topic=%s key=%s err=%s", msg.topic(), msg.key(), err)
    return _cb


def to_json(obj) -> str:
    return json.dumps(obj, default=str, separators=(",", ":"))
