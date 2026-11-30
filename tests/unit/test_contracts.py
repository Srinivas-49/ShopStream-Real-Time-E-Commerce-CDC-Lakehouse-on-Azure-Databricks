import io
import json
import pathlib
from datetime import datetime, timezone

from fastavro import parse_schema, schemaless_reader, schemaless_writer

CONTRACTS = pathlib.Path(__file__).resolve().parents[2] / "contracts"
CURRENT = json.loads((CONTRACTS / "clickstream_event.avsc").read_text())
HISTORY = {p.name: json.loads(p.read_text()) for p in sorted((CONTRACTS / "history").glob("clickstream_event.v*.avsc"))}

SAMPLE_V1 = {"event_id": "e1", "session_id": "s1", "customer_id": 7, "event_type": "purchase",
             "product_id": 3, "price": 19.99, "device": "web", "event_ts": datetime(2026, 1, 1, tzinfo=timezone.utc)}


def encode(schema, record):
    buf = io.BytesIO()
    schemaless_writer(buf, parse_schema(schema), record)
    return buf.getvalue()


def test_contract_is_valid_avro():
    parse_schema(CURRENT)


def test_new_schema_reads_every_old_version():
    for name, old in HISTORY.items():
        data = encode(old, SAMPLE_V1)
        decoded = schemaless_reader(io.BytesIO(data), parse_schema(old), parse_schema(CURRENT))
        assert decoded["event_id"] == "e1", name
        assert decoded["campaign_id"] is None, name


def test_every_added_field_has_a_default():
    for name, old in HISTORY.items():
        old_fields = {f["name"] for f in old["fields"]}
        for field in CURRENT["fields"]:
            if field["name"] not in old_fields:
                assert "default" in field, f"new field '{field['name']}' needs a default (vs {name})"


def test_producer_cannot_encode_a_wrong_event():
    bad = dict(SAMPLE_V1, event_type="refund")
    try:
        encode(CURRENT, bad)
    except Exception:
        return
    raise AssertionError("an event that breaks the contract was encoded")
