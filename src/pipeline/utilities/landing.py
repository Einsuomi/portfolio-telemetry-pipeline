"""One Auto Loader reader shared by every bronze table.

Three sources, one set of options. That is the point: the options below are not stylistic
— `cloudFiles.partitionColumns` and the rescued-data column are both load-bearing for
drift detection, and a source that quietly lost one of them would still run, still look
healthy, and still be wrong. Sharing the reader makes forgetting one impossible rather
than unlikely.
"""

from pyspark.sql import functions as F


def landing_stream(spark, catalog: str, source: str, schema: str):
    """Stream one landing directory into bronze, faithfully.

    `spark` is passed in rather than imported: it is a global injected into pipeline
    source files, and an imported module does not see it.
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        # Populates extract_ts from the directory name. The schema declares it too;
        # both are set because it is not known which one is load-bearing (design.md §6).
        .option("cloudFiles.partitionColumns", "extract_ts")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        # No cloudFiles.schemaLocation — inside a pipeline that is managed for us, and
        # setting it by hand is how you end up with a checkpoint nobody owns.
        # No cloudFiles.schemaEvolutionMode either: with an explicit schema the default
        # is already `none`, which is what §6 wants.
        .schema(schema)
        .load(f"/Volumes/{catalog}/landing/raw/{source}")
        .select(
            "*",
            # Which file a row came from, so a suspect row can be traced back to the
            # bytes that produced it. This is what makes the fix loop in §6 possible.
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_file_ts"),
            # When the row entered the lake. Useful for debugging, and deliberately not
            # what silver sequences on — see design.md §4 on why that is `id`.
            F.current_timestamp().alias("_ingest_ts"),
        )
    )
