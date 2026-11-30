import json
import logging
import os
import sys
import time

import psycopg
import requests
from confluent_kafka.admin import AdminClient

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("source-monitor")

CONNECT_URL = os.environ.get("CONNECT_URL", "http://connect:8083")
CONNECTOR_NAME = "shop-postgres-cdc"
CONNECTOR_FILE = os.environ.get("CONNECTOR_FILE", "/app/debezium/postgres-cdc-connector.json")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://shop:shop_pw@postgres:5432/shopdb")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
SLOT_NAME = "shop_cdc_slot"
MAX_SLOT_LAG_MB = int(os.environ.get("MAX_SLOT_LAG_MB", "1024"))
WEBHOOK = os.environ.get("ALERT_WEBHOOK_URL")
CHECK_EVERY_SECONDS = 30

last_status = {}


def report(check, ok, message):
    status = "OK" if ok else message
    if last_status.get(check) != status:
        level = "RECOVERED" if ok else "PROBLEM"
        log.warning("%s %s: %s", level, check, message)
        if WEBHOOK:
            try:
                requests.post(WEBHOOK, json={"text": f"[ShopStream {level}] {check}: {message}"}, timeout=10)
            except Exception as e:
                log.error("webhook failed: %s", e)
    last_status[check] = status


def check_debezium():
    try:
        r = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status", timeout=10)
        if r.status_code == 404:
            with open(CONNECTOR_FILE) as f:
                requests.post(f"{CONNECT_URL}/connectors", json=json.load(f), timeout=30).raise_for_status()
            report("debezium", False, "connector was missing -> registered again")
            return
        r.raise_for_status()
        status = r.json()
        states = [status["connector"]["state"]] + [t["state"] for t in status["tasks"]]
        if all(s == "RUNNING" for s in states):
            report("debezium", True, "connector and task RUNNING")
        elif "FAILED" in states:
            trace = next((t.get("trace", "") for t in status["tasks"] if t["state"] == "FAILED"), "")
            requests.post(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/restart?includeTasks=true&onlyFailed=true",
                          timeout=30)
            report("debezium", False, f"FAILED -> restarted. Reason: {trace[:200]}")
        else:
            report("debezium", False, f"state {states} (paused or starting)")
    except requests.RequestException as e:
        report("debezium", False, f"Kafka Connect not reachable: {e}")


def check_replication_slot():
    try:
        with psycopg.connect(DATABASE_URL, connect_timeout=10) as conn:
            row = conn.execute(
                """SELECT active,
                          pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) / 1024 / 1024 AS lag_mb
                   FROM pg_replication_slots WHERE slot_name = %s""", (SLOT_NAME,)).fetchone()
        if row is None:
            report("postgres_slot", False, "replication slot MISSING - Debezium will take a new snapshot "
                                           "(snapshot.mode=when_needed); Silver MERGE keeps it duplicate-free")
        elif not row[0]:
            report("postgres_slot", False, f"slot INACTIVE (no reader), holding {row[1]:.0f} MB of WAL")
        elif row[1] > MAX_SLOT_LAG_MB:
            report("postgres_slot", False, f"slot lag {row[1]:.0f} MB > {MAX_SLOT_LAG_MB} MB - Debezium is behind")
        else:
            report("postgres_slot", True, f"active, lag {row[1]:.1f} MB")
    except Exception as e:
        report("postgres", False, f"Postgres not reachable: {e}")
        return
    report("postgres", True, "reachable")


def check_kafka():
    try:
        topics = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP}).list_topics(timeout=10).topics
        report("kafka", True, f"reachable, {len(topics)} topics")
    except Exception as e:
        report("kafka", False, f"Kafka not reachable: {e}")


log.info("source monitor started (every %ss)", CHECK_EVERY_SECONDS)
while True:
    check_kafka()
    check_debezium()
    check_replication_slot()
    time.sleep(CHECK_EVERY_SECONDS)
