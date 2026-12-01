from pyspark.sql import Window, functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from shopstream.ops import sql_with_retry


def parse_debezium(bronze_df, columns):
    row_schema = StructType([StructField(c, StringType()) for c in columns])
    envelope = StructType([
        StructField("before", row_schema),
        StructField("after", row_schema),
        StructField("op", StringType()),
        StructField("source", StructType([StructField("lsn", LongType()),
                                          StructField("ts_ms", LongType())])),
    ])
    parsed = bronze_df.select(F.from_json("value", envelope).alias("e")).filter("e.op IS NOT NULL")

    values = [F.coalesce(F.col(f"e.after.{c}"), F.col(f"e.before.{c}")).alias(c) for c in columns]

    return parsed.select(
        *values,
        F.col("e.op").alias("_op"),
        F.col("e.source.lsn").alias("_seq"),
        (F.col("e.source.ts_ms") / 1000).cast("timestamp").alias("_event_ts"),
    )


def merge_scd1(spark, changes, target, keys, cols):
    newest_first = Window.partitionBy(*keys).orderBy(F.col("_seq").desc())
    latest = (changes.withColumn("rn", F.row_number().over(newest_first))
                     .filter("rn = 1").drop("rn"))
    latest.createOrReplaceTempView("scd1_source")
    session = latest.sparkSession

    join_condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    all_cols = keys + cols
    update_list = ", ".join(f"t.{c} = s.{c}" for c in cols)
    insert_cols = ", ".join(all_cols)
    insert_vals = ", ".join(f"s.{c}" for c in all_cols)

    sql_with_retry(session, f"""
        MERGE INTO {target} t
        USING scd1_source s
        ON {join_condition}
        WHEN MATCHED AND (t._seq IS NULL OR s._seq > t._seq) THEN UPDATE SET
            {update_list},
            t.is_deleted  = (s._op = 'd'),
            t._seq        = s._seq,
            t._updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT ({insert_cols}, is_deleted, _seq, _updated_at)
            VALUES ({insert_vals}, s._op = 'd', s._seq, current_timestamp())
    """)


def merge_scd2(spark, changes, target, keys, tracked, snapshot_is_authoritative=False):
    hash_input = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in tracked]
    changes = changes.withColumn("_hash", F.sha2(F.concat_ws("|", *hash_input), 256))

    if snapshot_is_authoritative:
        changes = changes.withColumn("_op", F.when(F.col("_op") == "r", "u").otherwise(F.col("_op")))
    real = changes.filter("_op <> 'r'")
    seed = (changes.filter("_op = 'r'")
                   .join(real.select(*keys).distinct(), keys, "left_anti")
                   .withColumn("_rn", F.row_number().over(
                       Window.partitionBy(*keys).orderBy(F.col("_event_ts").desc())))
                   .filter("_rn = 1").drop("_rn"))
    changes = real.unionByName(seed)

    oldest_first = Window.partitionBy(*keys).orderBy(F.col("_seq").asc_nulls_first())
    changes = changes.withColumn("change_no", F.row_number().over(oldest_first))
    rounds = changes.agg(F.max("change_no")).first()[0] or 0

    for round_no in range(1, rounds + 1):
        this_round = changes.filter(F.col("change_no") == round_no)
        already = spark.table(target).groupBy(*keys).agg(F.max("_seq").alias("_done_seq"))
        this_round = (this_round.join(already, keys, "left")
                                .filter("_done_seq IS NULL OR (_seq > _done_seq AND _op <> 'r')")
                                .drop("_done_seq"))
        this_round.createOrReplaceTempView("scd2_source")
        _classic_scd2_merge(this_round.sparkSession, target, keys, tracked)


def _classic_scd2_merge(spark, target, keys, tracked):
    k = keys[0]
    cols = keys + tracked
    col_list = ", ".join(cols)
    s_col_list = ", ".join(f"s.{c}" for c in cols)

    sql_with_retry(spark, f"""
        MERGE INTO {target} t
        USING (
            SELECT s.{k} AS merge_key, s.* FROM scd2_source s

            UNION ALL

            SELECT NULL AS merge_key, s.*
            FROM scd2_source s
            JOIN {target} cur ON cur.{k} = s.{k} AND cur.is_current = true
            WHERE s._op <> 'd' AND s._hash <> cur._hash
        ) s
        ON t.{k} = s.merge_key AND t.is_current = true

        WHEN MATCHED AND (s._hash <> t._hash OR s._op = 'd') THEN UPDATE SET
            t.is_current   = false,
            t.effective_to = s._event_ts

        WHEN NOT MATCHED AND s._op <> 'd' THEN INSERT
            ({col_list}, _hash, effective_from, effective_to, is_current, _seq)
            VALUES ({s_col_list}, s._hash, s._event_ts, NULL, true, s._seq)
    """)
