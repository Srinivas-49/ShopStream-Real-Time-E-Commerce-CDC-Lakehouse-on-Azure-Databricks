from dataclasses import dataclass

from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    condition: str
    action: str = "quarantine"


class DataQualityError(Exception):
    pass


def _failed_rule_names(rules):
    checks = []
    for rule in rules:
        passed = F.coalesce(F.expr(rule.condition), F.lit(False))
        checks.append(F.when(~passed, F.lit(rule.name)))
    if not checks:
        return F.array().cast("array<string>")
    return F.array_compact(F.array(*checks))


def apply_rules(df, rules):
    blocking_rules = [r for r in rules if r.action in ("quarantine", "fail")]
    warning_rules = [r for r in rules if r.action == "warn"]

    tagged = (df.withColumn("_dq_errors", _failed_rule_names(blocking_rules))
                .withColumn("_dq_warnings", _failed_rule_names(warning_rules))
                .cache())

    count_exprs = []
    for rule in rules:
        column = "_dq_warnings" if rule.action == "warn" else "_dq_errors"
        count_exprs.append(F.sum(F.array_contains(column, rule.name).cast("int")).alias(rule.name))
    counts = {name: int(v or 0) for name, v in tagged.agg(*count_exprs).first().asDict().items()}

    for rule in rules:
        if rule.action == "fail" and counts[rule.name] > 0:
            raise DataQualityError(f"rule {rule.name} failed for {counts[rule.name]} rows")

    valid = tagged.filter(F.size("_dq_errors") == 0).drop("_dq_errors")
    quarantine = (tagged.filter(F.size("_dq_errors") > 0)
                        .withColumn("_quarantined_at", F.current_timestamp()))
    return valid, quarantine, counts


def quarantine_bad_rows(spark, df, rules, ops_schema, source, batch_id=None):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {ops_schema}.quarantine (
        source STRING, failed_rules ARRAY<STRING>, payload STRING, batch_id BIGINT,
        quarantined_at TIMESTAMP, reprocessed BOOLEAN)
        USING DELTA CLUSTER BY (source, quarantined_at)""")

    valid, bad, counts = apply_rules(df, rules)

    payload_cols = [c for c in bad.columns if c not in ("_dq_errors", "_dq_warnings", "_quarantined_at")]
    (bad.select(F.lit(source).alias("source"),
                F.col("_dq_errors").alias("failed_rules"),
                F.to_json(F.struct(*payload_cols)).alias("payload"),
                F.lit(batch_id).cast("bigint").alias("batch_id"),
                F.current_timestamp().alias("quarantined_at"),
                F.lit(False).alias("reprocessed"))
        .write.format("delta").mode("append").saveAsTable(f"{ops_schema}.quarantine"))

    write_dq_metrics(spark, ops_schema, source, batch_id or 0, df.count(), counts)
    return valid


def write_dq_metrics(spark, ops_schema, table, batch_id, total, counts):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {ops_schema}.dq_results (
        table_name STRING, batch_id BIGINT, rule STRING, failed_rows BIGINT,
        total_rows BIGINT, checked_at TIMESTAMP) USING DELTA""")
    rows = [(table, int(batch_id), rule, failed, int(total)) for rule, failed in counts.items()]
    if rows:
        (spark.createDataFrame(rows, "table_name string, batch_id long, rule string, "
                                     "failed_rows long, total_rows long")
              .withColumn("checked_at", F.current_timestamp())
              .write.format("delta").mode("append").saveAsTable(f"{ops_schema}.dq_results"))
