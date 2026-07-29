# Databricks notebook source
# Phase 0 (docs/implementation-plan.md): how does Auto Loader treat a Hive partition
# column when the schema is provided explicitly?
#
# Why this is worth a notebook. Bronze declares its schema by hand and silver asserts
# `_rescued_data IS NULL` as the drift alarm (design.md §6). But `extract_dt` is not in
# the file body — it only exists as a directory name. If Auto Loader treats a path
# column as unexpected data, every single row lands with a non-null `_rescued_data`,
# silver is red from the first run, and the alarm that ties this repo to the site repo
# is worthless. The docs say partition columns are "not considered for schema
# evolution", which implies they are ignored, but never says so outright.
#
# Two questions, one per read below:
#   A. declared in the schema AND named in cloudFiles.partitionColumns
#      -> does extract_dt populate from the directory name, with nothing rescued?
#   B. present in the path but ABSENT from the schema
#      -> ignored, or rescued? (this is the case that would break the design)
#
# Throwaway. Scratch volume path, fake rows, no Supabase call, no real telemetry. The
# last cell deletes everything it created.
#
# This is a standalone Auto Loader read, not a pipeline. Same cloudFiles source, so the
# answer transfers — a pipeline would just manage schemaLocation and checkpoint itself.

# COMMAND ----------

import json

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "portfolio_website")
catalog = dbutils.widgets.get("catalog")

# Under the landing volume but outside raw/events/, so bronze never reads it.
SCRATCH = f"/Volumes/{catalog}/landing/raw/_scratch/partition_check"
DATA = f"{SCRATCH}/events"

# COMMAND ----------

# Three tiny files, one per extract_dt directory — the same shape the extract produces,
# one file per daily run. Values are invented; the columns just have to look like an
# event so the schema below is realistic.
#
# Note what is NOT here: no `extract_dt` field in any row. That is the whole point. If
# extract_dt shows up in the output it can only have come from the directory name.
FIXTURES = {
    "2026-07-27": [
        {"id": 1, "event_type": "page_view", "ts": "2026-07-27T10:00:00Z", "path": "/"},
        {"id": 2, "event_type": "dwell", "ts": "2026-07-27T10:01:00Z", "path": "/"},
    ],
    "2026-07-28": [
        {"id": 3, "event_type": "page_view", "ts": "2026-07-28T11:00:00Z", "path": "/work"},
        {"id": 4, "event_type": "dwell", "ts": "2026-07-28T11:02:00Z", "path": "/work"},
    ],
    "2026-07-29": [
        {"id": 5, "event_type": "page_view", "ts": "2026-07-29T12:00:00Z", "path": "/about"},
        {"id": 6, "event_type": "dwell", "ts": "2026-07-29T12:03:00Z", "path": "/about"},
    ],
}

for extract_dt, rows in FIXTURES.items():
    directory = f"{DATA}/extract_dt={extract_dt}"
    dbutils.fs.mkdirs(directory)
    with open(f"{directory}/events.ndjson", "w") as f:
        for row in rows:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")
    print(f"wrote {len(rows)} rows -> {directory}")

# COMMAND ----------


def run(name: str, schema_ddl: str, partition_columns: str | None):
    """One Auto Loader read into a throwaway table. availableNow drains every existing
    file and stops, which is what makes a streaming source usable in a notebook."""
    target = f"{catalog}.bronze.scratch_partition_check_{name}"
    spark.sql(f"DROP TABLE IF EXISTS {target}")
    dbutils.fs.rm(f"{SCRATCH}/_state/{name}", recurse=True)

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.schemaLocation", f"{SCRATCH}/_state/{name}/schema")
        .schema(schema_ddl)
    )
    if partition_columns:
        reader = reader.option("cloudFiles.partitionColumns", partition_columns)

    query = (
        reader.load(DATA)
        .withColumn("file_path", F.col("_metadata.file_path"))
        .writeStream.option("checkpointLocation", f"{SCRATCH}/_state/{name}/checkpoint")
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    return spark.table(target)


# COMMAND ----------

# --- A. declared in the schema and named as a partition column ---------------------
#
# extract_dt as DATE, exactly as design.md §6 specifies for bronze.

SCHEMA_A = """
  id BIGINT,
  event_type STRING,
  ts STRING,
  path STRING,
  extract_dt DATE,
  _rescued_data STRING
"""

a = run("a", SCHEMA_A, partition_columns="extract_dt")

print("columns:", a.columns)

# The decisive check for A: does the value in the column match the directory the row's
# file came from? A match proves it was populated from the path, since no row body
# contains extract_dt.
a.select(
    F.count("*").alias("rows"),
    F.sum(F.col("extract_dt").isNull().cast("int")).alias("extract_dt_null"),
    F.sum(F.col("_rescued_data").isNotNull().cast("int")).alias("rescued_rows"),
    F.sum(
        (
            F.col("extract_dt").cast("string")
            != F.regexp_extract(F.col("file_path"), r"extract_dt=([0-9-]{10})", 1)
        ).cast("int")
    ).alias("path_mismatches"),
).show(truncate=False)

# Expected if the design holds: rows=6, extract_dt_null=0, rescued_rows=0,
# path_mismatches=0.

# COMMAND ----------

# --- B. present in the path, absent from the schema --------------------------------
#
# The failure case. Same files, but bronze has never heard of extract_dt — which is
# what happens the day a new partition level is added to the landing layout without a
# matching schema change here.

SCHEMA_B = """
  id BIGINT,
  event_type STRING,
  ts STRING,
  path STRING,
  _rescued_data STRING
"""

b = run("b", SCHEMA_B, partition_columns=None)

print("columns:", b.columns)
print("extract_dt appeared anyway:", "extract_dt" in b.columns)

b.select(
    F.count("*").alias("rows"),
    F.sum(F.col("_rescued_data").isNotNull().cast("int")).alias("rescued_rows"),
).show(truncate=False)

# _rescued_data is JSON, so read it directly rather than guessing. It is fixture data,
# not telemetry, so printing it here is safe — do not copy this cell onto a real table.
b.select("_rescued_data").distinct().show(truncate=False)

# Three possible answers, three different consequences:
#   rescued_rows = 0, no extract_dt column -> ignored. Design holds as written.
#   rescued_rows = 0, extract_dt column present -> silently inferred. Also fine, and it
#       means cloudFiles.partitionColumns is belt-and-braces rather than load-bearing.
#   rescued_rows = 6 -> every unexpected path column poisons the drift alarm. Bronze
#       must then declare every partition column explicitly and silver's expectation
#       needs rethinking. Write this up in design.md §6 before going further.

# COMMAND ----------

# --- cleanup ------------------------------------------------------------------------
#
# Separate cell on purpose: inspect the results above first, then run this.

for name in ["a", "b"]:
    spark.sql(f"DROP TABLE IF EXISTS {catalog}.bronze.scratch_partition_check_{name}")
dbutils.fs.rm(SCRATCH, recurse=True)
print("scratch tables and", SCRATCH, "removed")
