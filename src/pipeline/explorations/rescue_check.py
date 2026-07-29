# Databricks notebook source
# Phase 2 (docs/implementation-plan.md), design.md §9 step 4: does _rescued_data actually
# catch drift, per field, without losing the row?
#
# Why this is worth a notebook. Silver's whole drift alarm is one expectation —
# `_rescued_data IS NULL` — and two claims are riding on it that nothing has yet tested:
#
#   A. an ADDED column is rescued rather than dropped. This is the case the source
#      contract calls normal ("every column is nullable and additive").
#   B. a TYPE FLIP is rescued. This one is only true because bronze declares real types.
#      Had bronze been all-STRING as the plan originally said, `dwell_seconds: "abc"`
#      would parse fine and drift would be silent. The decision to type bronze
#      (2026-07-29) is what this cell is really checking.
#
# And for both: the rest of the row must survive. Rescue is documented as per-field, and
# if it were per-row instead then one bad value would cost a whole beacon.
#
# Throwaway. Scratch volume path, invented rows, no Supabase call, no real telemetry. The
# last cell deletes everything it created.
#
# Deliberately NOT run against the real landing zone: that zone is immutable by policy
# and prevent_destroy by configuration, so a corrupt file landed there is permanent.
#
# This is a standalone Auto Loader read, not a pipeline. Same cloudFiles source and the
# same options, so the answer transfers — a pipeline just manages schemaLocation itself.

# COMMAND ----------

import json

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "portfolio_website")
catalog = dbutils.widgets.get("catalog")

# Under the landing volume but outside raw/events/, so bronze never reads it.
SCRATCH = f"/Volumes/{catalog}/landing/raw/_scratch/rescue_check"
DATA = f"{SCRATCH}/events"

# COMMAND ----------

# A copy of EVENTS_SCHEMA from utilities/schemas.py rather than an import: an exploration
# notebook runs outside the pipeline's root_path, so `utilities` is not importable here.
# The copy is allowed to go stale — like partition_check.py, this file is the record of a
# check that was run once, not live code. What is under test is Auto Loader's behaviour,
# and that does not depend on the column list being current.
EVENTS_SCHEMA = """
  id BIGINT,
  ts TIMESTAMP,
  event_type STRING,
  path STRING,
  referrer STRING,
  country STRING,
  device STRING,
  ip_hash STRING,
  view_id STRING,
  dwell_seconds INT,
  scroll_pct INT,
  section STRING,
  bot_name STRING,
  is_webdriver BOOLEAN,
  src STRING,
  env STRING,
  extract_ts STRING,
  _rescued_data STRING
"""

# One file, four rows, each a different kind of day.
#
# Every row carries a usable `path` and `event_type`. That is the control: if rescue is
# per field, those survive on every row including the broken ones, and only the offending
# column goes null.
FIXTURES = [
    # 1. clean — the baseline. Anything non-null in _rescued_data here means the check
    #    itself is broken, not the data.
    {
        "id": 1,
        "ts": "2026-07-29T10:00:00+00:00",
        "event_type": "page_view",
        "path": "/",
        "env": "prod",
        "is_webdriver": False,
        "scroll_pct": 40,
    },
    # 2. type flip on an INT — the case that only works because bronze is typed.
    {
        "id": 2,
        "ts": "2026-07-29T10:01:00+00:00",
        "event_type": "page_dwell",
        "path": "/work",
        "env": "prod",
        "dwell_seconds": "abc",
    },
    # 3. type flip on a BOOLEAN — a string where a bool belongs, the shape a JS `"true"`
    #    bug actually takes.
    {
        "id": 3,
        "ts": "2026-07-29T10:02:00+00:00",
        "event_type": "page_view",
        "path": "/about",
        "env": "prod",
        "is_webdriver": "yes",
    },
    # 4. an added column — the site ships a migration, this repo has not caught up. The
    #    contract calls this normal, so it must be loud rather than fatal.
    {
        "id": 4,
        "ts": "2026-07-29T10:03:00+00:00",
        "event_type": "page_view",
        "path": "/essays/x",
        "env": "prod",
        "viewport_width": 1440,
    },
]

directory = f"{DATA}/extract_ts=20260729T999999Z"
dbutils.fs.mkdirs(directory)
with open(f"{directory}/events.ndjson", "w") as f:
    for row in FIXTURES:
        f.write(json.dumps(row, separators=(",", ":")) + "\n")
print(f"wrote {len(FIXTURES)} rows -> {directory}")

# COMMAND ----------

target = f"{catalog}.bronze.scratch_rescue_check"
spark.sql(f"DROP TABLE IF EXISTS {target}")
dbutils.fs.rm(f"{SCRATCH}/_state", recurse=True)

# Same options as utilities/landing.py, plus the schemaLocation a pipeline would manage.
query = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.partitionColumns", "extract_ts")
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    .option("cloudFiles.schemaLocation", f"{SCRATCH}/_state/schema")
    .schema(EVENTS_SCHEMA)
    .load(DATA)
    .writeStream.option("checkpointLocation", f"{SCRATCH}/_state/checkpoint")
    .trigger(availableNow=True)
    .toTable(target)
)
query.awaitTermination()

result = spark.table(target)

# COMMAND ----------

# The decisive check. Per id: was it rescued, and did the untouched fields survive?
result.select(
    "id",
    F.col("_rescued_data").isNotNull().alias("rescued"),
    "path",  # never malformed on any row — must be populated on all four
    "dwell_seconds",
    "is_webdriver",
).orderBy("id").show(truncate=False)

# Expected if the design holds:
#   id=1  rescued=false  path=/           dwell=null  webdriver=false
#   id=2  rescued=true   path=/work       dwell=NULL  webdriver=null   <- INT flip nulled
#   id=3  rescued=true   path=/about      dwell=null  webdriver=NULL   <- BOOL flip nulled
#   id=4  rescued=true   path=/essays/x   dwell=null  webdriver=null   <- added column
#
# `path` populated on all four rows is the per-field claim. If it is null on 2, 3 or 4,
# rescue is per ROW, one bad field costs a whole beacon, and design.md §6 needs rewriting.

# COMMAND ----------

# What actually landed in the rescue column. Fixture data, invented — safe to print here.
# Do NOT copy this cell onto a real bronze table: CLAUDE.md rule 2.
result.select("id", "_rescued_data").orderBy("id").show(truncate=False)

# Expect the offending field and its value, plus the source file path. Row 4 should show
# `viewport_width`, which is the proof that an added column is captured in the raw bytes
# and can therefore be reconstructed by a FULL REFRESH once the schema declares it —
# the retroactive-schema property design.md §3 is built on.

# COMMAND ----------

# --- verdict -------------------------------------------------------------------------
#
# Unlike partition_check.py, this check has a definite expected answer, so it states it
# rather than leaving a human to eyeball the tables above. That also makes the notebook
# safe to run as a job: the verdict travels out in the exit value, so cleanup below can
# delete the evidence without destroying the result.

landed = {r["id"]: r for r in result.collect()}

checks = {
    # A row is never lost to a bad field.
    "all_four_rows_landed": sorted(landed) == [1, 2, 3, 4],
    # The clean row is clean — if this fails the harness is wrong, not the data.
    "clean_row_not_rescued": landed[1]["_rescued_data"] is None,
    # Typed bronze earns its keep: both flips are caught.
    "int_type_flip_rescued": landed[2]["_rescued_data"] is not None,
    "bool_type_flip_rescued": landed[3]["_rescued_data"] is not None,
    # The case the contract calls normal.
    "added_column_rescued": landed[4]["_rescued_data"] is not None,
    "added_column_name_captured": "viewport_width" in (landed[4]["_rescued_data"] or ""),
    # Rescue is per field, not per row: the untouched columns survive on every row.
    "path_survives_on_every_row": all(landed[i]["path"] for i in (1, 2, 3, 4)),
    # And the offending column nulls itself rather than landing a garbage value.
    "flipped_int_nulled": landed[2]["dwell_seconds"] is None,
    "flipped_bool_nulled": landed[3]["is_webdriver"] is None,
}

for name, passed in checks.items():
    print(f"  {'PASS' if passed else 'FAIL'}  {name}")

# COMMAND ----------

# --- cleanup -------------------------------------------------------------------------

spark.sql(f"DROP TABLE IF EXISTS {target}")
dbutils.fs.rm(SCRATCH, recurse=True)
print("scratch table and", SCRATCH, "removed")

dbutils.notebook.exit(json.dumps({"passed": all(checks.values()), "checks": checks}))
