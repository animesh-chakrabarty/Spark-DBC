import re


def _to_table_name(folder_name):
    # "OrderItems/" -> "order_items"
    name = folder_name.rstrip("/")
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name)
    return re.sub(r"[^0-9a-zA-Z_]", "_", name).lower()


def stream_table(source_path, table_path, checkpoint_path, full_table_name, spark):
    """Incrementally ingest one folder of CSVs into one Unity Catalog Delta table."""
    # Auto Loader reads CSV columns as STRING unless cloudFiles.inferColumnTypes=true.
    # Kept as STRING on purpose for bronze: bad values can't fail the load; cast in silver.
    df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", "csv")\
        .option("header", True)\
        .option("cloudFiles.schemaLocation", checkpoint_path)\
        .option("cloudFiles.schemaEvolutionMode", "rescue")\
        .load(source_path)\
        .selectExpr(
            "*",
            "_metadata.file_path AS _source_file",
            "current_timestamp() AS _ingested_at",
        )

    # toTable() registers the table in Unity Catalog; the "path" option makes it an
    # external table whose Delta files live in R2 (start(path) alone never registers it).
    query = df.writeStream.format("delta")\
        .option("checkpointLocation", checkpoint_path)\
        .option("path", table_path)\
        .trigger(availableNow=True)\
        .toTable(full_table_name)

    # Block until all new files are processed so the Spark Connect session isn't
    # closed while the query is still running.
    query.awaitTermination()

    print(f"{source_path} -> {full_table_name}: {_count_input_rows(query)} new rows")


def _count_input_rows(query):
    """Rows ingested by a finished query, summed per source.

    The top-level progress["numInputRows"] is not reliable on Databricks: it is
    null inside Databricks jobs (the Databricks Connect client only works because
    it rebuilds it locally from the per-source counts). So sum the source counts
    ourselves, and treat missing values as 0 - this is only a log line and must
    never fail a successful ingestion.
    """
    return sum(
        source.get("numInputRows") or 0
        for progress in query.recentProgress
        for source in (progress.get("sources") or [])
    )


def stream_data(source_root, bronze_root, metadata_root, spark, target_schema="ecom.bronze"):
    """One stream per sub-folder of source_root; each folder becomes its own table.

    Every stream gets its own checkpoint (metadata_root/<catalog>/<schema>/<table>)
    and data location (bronze_root/<catalog>/<schema>/<table>). Including the target
    in the paths means a different catalog/schema gets fresh checkpoints and its own
    storage, so it doesn't inherit "already processed" state or collide with another
    table's external location. Folders are re-discovered on each run, so a new
    folder is picked up automatically as a new table.
    """
    source_root, bronze_root, metadata_root = (
        p.rstrip("/") for p in (source_root, bronze_root, metadata_root)
    )
    target_parts = [p.strip("`") for p in target_schema.split(".")]
    target_dir = "/".join(target_parts)

    folders = [f for f in spark.sql(f"LIST '{source_root}/'").collect() if f.name.endswith("/")]
    if not folders:
        print(f"No sub-folders found under {source_root}/")
        return

    for folder in folders:
        table = _to_table_name(folder.name)
        stream_table(
            source_path=folder.path,
            table_path=f"{bronze_root}/{target_dir}/{table}",
            checkpoint_path=f"{metadata_root}/{target_dir}/{table}",
            # Back-quote each part so names like "streaming-catalog" are valid identifiers.
            full_table_name=".".join(f"`{p}`" for p in [*target_parts, table]),
            spark=spark,
        )
