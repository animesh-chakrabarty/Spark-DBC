"""Lakeflow Job entry point: ingest new CSVs from R2 into bronze Delta tables.

Runs *inside* Databricks (serverless job compute), so Spark is already available:
no Databricks Connect, profile, or local certificate workarounds are needed here.
Paths and the target schema come from the job's task parameters.
"""
import argparse
import sys

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser()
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
    from src.streaming.autoloader import stream_data

    spark = SparkSession.builder.getOrCreate()
    stream_data(
        args.source_root,
        args.bronze_root,
        args.metadata_root,
        spark,
        target_schema=args.target_schema,
    )


if __name__ == "__main__":
    main()
