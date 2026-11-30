import json

from shopstream.cdc import parse_debezium

COLUMNS = ["customer_id", "city"]


def msg(op, before, after, lsn):
    return json.dumps({"before": before, "after": after, "op": op,
                       "source": {"lsn": lsn, "ts_ms": 1700000000000 + lsn}})


def test_parse_create_update_delete(spark):
    raw = spark.createDataFrame([
        (msg("c", None, {"customer_id": "1", "city": "Austin"}, 10),),
        (msg("u", {"customer_id": "1", "city": "Austin"}, {"customer_id": "1", "city": "Seattle"}, 20),),
        (msg("d", {"customer_id": "1", "city": "Seattle"}, None, 30),),
        ("not json at all",),
    ], "value string")

    out = {r["_seq"]: r for r in parse_debezium(raw, COLUMNS).collect()}

    assert len(out) == 3
    assert out[10]["_op"] == "c" and out[10]["city"] == "Austin"
    assert out[20]["city"] == "Seattle"
    assert out[30]["_op"] == "d" and out[30]["customer_id"] == "1"
