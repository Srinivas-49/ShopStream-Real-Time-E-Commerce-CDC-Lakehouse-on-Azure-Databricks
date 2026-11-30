import pytest

from shopstream.dq import DataQualityError, Rule, apply_rules


def test_rows_are_split_into_valid_and_quarantine(spark):
    df = spark.createDataFrame(
        [("e1", "purchase", 10.0), ("e2", "bogus", 5.0), (None, "page_view", 1.0)],
        "event_id string, event_type string, price double")
    rules = [Rule("id_not_null", "event_id IS NOT NULL"),
             Rule("valid_type", "event_type IN ('page_view','purchase')")]

    valid, bad, counts = apply_rules(df, rules)

    assert [r.event_id for r in valid.collect()] == ["e1"]
    assert bad.count() == 2
    assert counts == {"id_not_null": 1, "valid_type": 1}


def test_null_condition_counts_as_failure(spark):
    df = spark.createDataFrame([(None,)], "price double")
    valid, bad, counts = apply_rules(df, [Rule("price_positive", "price > 0")])
    assert valid.count() == 0 and counts["price_positive"] == 1


def test_warn_rule_keeps_row(spark):
    df = spark.createDataFrame([(None,)], "customer_id int")
    valid, bad, counts = apply_rules(df, [Rule("known_customer", "customer_id IS NOT NULL", "warn")])
    row = valid.first()
    assert valid.count() == 1 and bad.count() == 0
    assert row["_dq_warnings"] == ["known_customer"]


def test_fail_rule_raises(spark):
    df = spark.createDataFrame([(None,)], "review_id long")
    with pytest.raises(DataQualityError):
        apply_rules(df, [Rule("id_required", "review_id IS NOT NULL", "fail")])
