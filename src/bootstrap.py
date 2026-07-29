# Databricks notebook source
# Bootstrap DDL for the three tables that Databricks Asset Bundles cannot express —
# bundles have resource types for catalogs, schemas and volumes, but not for plain Delta
# tables. Everything here is idempotent, so re-running is safe and never resets state.
#
# Order on a cold start:
#   1. CREATE CATALOG (below, or by hand) — the bundle's schemas need it to already exist
#   2. databricks bundle deploy          — schemas, volume, secret scope
#   3. databricks bundle run bootstrap   — this notebook
#
# Step 1 is separate because Free Edition's Unity Catalog REST API refuses to create a
# catalog against Default Storage, while SQL has no such restriction. See
# resources/catalog.yml.

# COMMAND ----------

dbutils.widgets.text("catalog", "portfolio_website")
catalog = dbutils.widgets.get("catalog")
print("bootstrapping catalog:", catalog)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")

# COMMAND ----------

# One row per Supabase source. Upstash is deliberately absent: its counters carry a
# 60-day TTL, so every run re-reads every daily key inside that window and there is no
# incremental position to remember.
#
# watermark_value is a STRING because its only consumer is a PostgREST query parameter
# (`?id=gt.12345`, `?started_at=gte.2026-07-28T09:00:00Z`). events and chat_messages
# watermark on the bigint identity id; chat_sessions has no identity column and
# watermarks on started_at. The extractor knows which column it is filtering on, so the
# type never needs to survive the round trip.
#
# watermark_column records which source column the value refers to — the unit of the
# value, without which the string is ambiguous. The extractor *writes* it and never
# reads it back: how each source is queried stays owned by code, so a bad edit here can
# never silently change extract behaviour.
#
# The row is written only after the landing write succeeds, so a crash in between
# re-lands overlapping rows rather than skipping them. Duplicates are normal here and
# are absorbed by silver's AUTO CDC — see docs/design.md §4.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.metadata.extract_watermark (
  source           STRING    NOT NULL COMMENT 'events | chat_sessions | chat_messages',
  watermark_column STRING    NOT NULL COMMENT 'source column the value refers to: id | started_at',
  watermark_value  STRING    NOT NULL COMMENT 'last id seen, or last started_at',
  updated_at       TIMESTAMP NOT NULL COMMENT 'set after a successful landing write',
  CONSTRAINT extract_watermark_pk PRIMARY KEY (source)
)
COMMENT 'Incremental extract position, one row per Supabase source.'
""")

# COMMAND ----------

# Right-to-erasure support. The landing zone is immutable and every layer is rebuilt
# from it by FULL REFRESH, so deleting a row from bronze does not survive a replay —
# design.md §7 is wrong on that point. Instead the subject is recorded here and
# anti-joined in silver, which keeps the landed bytes untouched and makes the deletion
# survive every rebuild.
#
# subject_type is generic because it is genuinely unknown which identifier a request
# will arrive with: session_id is per-visit and visible to the user, ip_hash is stable
# across visits but salted server-side and therefore unknowable to the person asking.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.metadata.deletion_requests (
  subject_type  STRING    NOT NULL COMMENT 'session_id | ip_hash',
  subject_value STRING    NOT NULL,
  requested_at  TIMESTAMP NOT NULL,
  note          STRING              COMMENT 'how the request arrived, for audit',
  CONSTRAINT deletion_requests_pk PRIMARY KEY (subject_type, subject_value)
)
COMMENT 'Erasure requests, anti-joined in silver so deletion survives a FULL REFRESH.'
""")

# COMMAND ----------

# Tags the site owner's own traffic so it can be excluded from gold. Structure is
# committed; the rows are not — an ip_hash is a salted hash of a real IP, and IPv4 has
# little enough entropy to be worth keeping out of a public diff. See rule 3 in
# CLAUDE.md. Seed it by hand in the workspace after this runs.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.metadata.owner_traffic (
  ip_hash  STRING    NOT NULL,
  note     STRING              COMMENT 'which device or network this hash came from',
  added_at TIMESTAMP NOT NULL,
  CONSTRAINT owner_traffic_pk PRIMARY KEY (ip_hash)
)
COMMENT 'Owner ip_hash values, excluded from gold. Seeded in the workspace, never committed.'
""")

# COMMAND ----------

for t in ["extract_watermark", "deletion_requests", "owner_traffic"]:
    n = spark.table(f"{catalog}.metadata.{t}").count()
    print(f"{catalog}.metadata.{t}: {n} rows")
