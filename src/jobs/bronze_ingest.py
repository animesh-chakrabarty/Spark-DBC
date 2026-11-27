"""Lakeflow Job entry point: ingest new CSVs from R2 into bronze Delta tables.

Runs *inside* Databricks (serverless job compute), so Spark is already available:
no Databricks Connect, profile, or local certificate workarounds are needed here.
Paths and the target schema come from the job's task parameters.
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description="Lakeflow bronze ingestion job")
    # Folder the bundle's files were deployed to. Serverless runs this script via
    # exec() without __file__, so the job passes it in explicitly.
    parser.add_argument("--bundle-root", required=True)
    parser.add_argument("--source-root", required=True)
    parser.add_argument("--bronze-root", required=True)
    parser.add_argument("--metadata-root", required=True)
    parser.add_argument("--target-schema", required=True)
    args = parser.parse_args()

    # Make `src.*` importable from the deployed bundle files.
    sys.path.insert(0, args.bundle_root)

    from src.utils.logger import setup_logger
    logger = setup_logger("bronze_ingest_job")

    start_time = time.time()
    logger.info("=" * 60)
    logger.info("Starting bronze_ingest Lakeflow Job task")
    logger.info("=" * 60)
    logger.info("Bundle root:   %s", args.bundle_root)
    logger.info("Source root:   %s", args.source_root)
    logger.info("Bronze root:   %s", args.bronze_root)
    logger.info("Metadata root: %s", args.metadata_root)
    logger.info("Target schema: %s", args.target_schema)

    from src.streaming.autoloader import stream_data

    logger.info("Acquiring SparkSession...")
    spark = SparkSession.builder.getOrCreate()
    logger.info("SparkSession acquired: Spark version %s", spark.version)

    try:
        stream_data(
            args.source_root,
            args.bronze_root,
            args.metadata_root,
            spark,
            target_schema=args.target_schema,
        )
        total_time = time.time() - start_time
        logger.info("=" * 60)
        logger.info("Lakeflow Job completed successfully in %.2fs", total_time)
        logger.info("=" * 60)
    except Exception:
        logger.exception("Lakeflow Job failed with error")
        sys.exit(1)


if __name__ == "__main__":
    main()
