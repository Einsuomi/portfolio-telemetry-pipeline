"""Shared silver plumbing: the bronze read, and erasure.

Both things here are shared for the same reason `landing.py` is: getting one of them
subtly wrong in one file would still run, still look healthy, and still be wrong.

`spark` is passed in rather than imported — it is a global injected into pipeline source
files, and an imported module does not see it.
"""

from pyspark.sql import functions as F

# The landing partition value. Path-safe rather than Spark-castable, which is why bronze
# declares it STRING and the cast lands here instead — design.md §2.
EXTRACT_TS_FORMAT = "yyyyMMdd'T'HHmmss'Z'"


def bronze_stream(spark, catalog: str, source: str):
    """Stream one bronze table, with `extract_ts` turned into a real timestamp.

    This is the *only* cast in silver. Every other column already arrives typed, because
    bronze declares real types rather than strings (design.md §6).
    """
    return spark.readStream.table(f"{catalog}.bronze.{source}").withColumn(
        "extract_ts", F.to_timestamp("extract_ts", EXTRACT_TS_FORMAT)
    )


def erased_ip_hashes(spark, catalog: str):
    """The `ip_hash` values an erasure request covers."""
    return (
        spark.read.table(f"{catalog}.metadata.deletion_requests")
        .where(F.col("subject_type") == "ip_hash")
        .select(F.col("subject_value").alias("ip_hash"))
    )


def erased_session_ids(spark, catalog: str):
    """Every `session_id` an erasure request covers, however the request was keyed.

    A request arriving as an `ip_hash` has to be resolved to session ids through
    **bronze**, not silver: silver.chat_sessions has already dropped the row that holds
    the mapping, so resolving there would erase the session and leave its messages behind.
    Which identifier a request arrives with is genuinely unpredictable — design.md §7.
    """
    requests = spark.read.table(f"{catalog}.metadata.deletion_requests")
    by_session = requests.where(F.col("subject_type") == "session_id").select(
        F.col("subject_value").alias("session_id")
    )
    by_ip = (
        spark.read.table(f"{catalog}.bronze.chat_sessions")
        .join(
            requests.where(F.col("subject_type") == "ip_hash"),
            F.col("ip_hash") == F.col("subject_value"),
        )
        .select("session_id")
    )
    return by_session.unionByName(by_ip).distinct()


def without_erased(df, erased, column: str):
    """Anti-join, spelled as a left outer join plus a null check.

    `df` is a stream and `erased` is a static Delta table, and **left anti is not in
    Spark's stream-static join support matrix** — only inner, left outer and left semi
    are. This form is the supported equivalent and is equally stateless.

    Note what streaming means for erasure: an AUTO CDC target is only rewritten where a
    key arrives again, so a request recorded *after* a row was written does not remove it
    until silver is FULL REFRESHed. That refresh is the operational step erasure needs;
    the landed bytes are never touched, so it is repeatable — design.md §7.
    """
    flagged = erased.select(column).distinct().withColumn("_erased", F.lit(True))
    return df.join(flagged, column, "left").where(F.col("_erased").isNull()).drop("_erased")
