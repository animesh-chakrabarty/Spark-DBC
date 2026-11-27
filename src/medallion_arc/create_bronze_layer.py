import time

from src.utils.logger import setup_logger

logger = setup_logger("medallion_bronze")


def create_bronze_layer(source_path, bronze_path, spark):
    logger.info("Starting create_bronze_layer batch process...")
    logger.info("  Source Path: %s", source_path)
    logger.info("  Bronze Path: %s", bronze_path)

    list_sql = f"LIST '{source_path}'"
    logger.info("Listing files via Spark SQL: %s", list_sql)
    try:
        files = spark.sql(list_sql).collect()
    except Exception:
        logger.exception("Failed to list files from %s", source_path)
        raise

    csv_files = [f for f in files if f.size > 0 and f.name.lower().endswith(".csv")]
    logger.info("Discovered %d valid CSV file(s) out of %d total item(s).", len(csv_files), len(files))

    for idx, file in enumerate(csv_files, start=1):
        start_time = time.time()
        table_name = file.name.split(".")[0]
        target_table = f"demo.bronze.{table_name}"
        table_path = f"{bronze_path}/{table_name}"

        logger.info("[%d/%d] Sourcing file: %s -> table: %s", idx, len(csv_files), file.path, target_table)
        try:
            df = spark.read.format("csv") \
                .option("header", True) \
                .option("inferSchema", True) \
                .load(file.path)

            df.write.format("delta") \
                .mode("append") \
                .option("path", table_path)\
                .saveAsTable(target_table)

            elapsed = time.time() - start_time
            logger.info("[%d/%d] Successfully wrote %s in %.2fs", idx, len(csv_files), target_table, elapsed)
        except Exception:
            logger.exception("Failed to process %s into %s", file.path, target_table)
            raise

    logger.info("create_bronze_layer completed successfully.")


def create_bronze_layer_dbutils(source_path, spark, dbutils):
    logger.info("Starting create_bronze_layer_dbutils batch process...")
    logger.info("  Source Path: %s", source_path)

    try:
        files = dbutils.fs.ls(source_path)
    except Exception:
        logger.exception("dbutils.fs.ls failed on path '%s'", source_path)
        raise

    csv_files = [i for i in files if i.name.lower().endswith(".csv") and getattr(i, "size", 1) > 0]
    logger.info("Discovered %d CSV file(s) using dbutils.fs.ls.", len(csv_files))

    for idx, i in enumerate(csv_files, start=1):
        start_time = time.time()
        table_name = i.name.split(".")[0]
        target_table = f"demo.bronze.{table_name}"

        logger.info("[%d/%d] Sourcing %s -> %s", idx, len(csv_files), i.path, target_table)
        try:
            df = spark.read.format("csv")\
                .option("header", True)\
                .option("inferSchema", True)\
                .load(i.path)

            df.write.format("delta")\
                .mode("append")\
                .saveAsTable(target_table)

            elapsed = time.time() - start_time
            logger.info("[%d/%d] Successfully wrote %s in %.2fs", idx, len(csv_files), target_table, elapsed)
        except Exception:
            logger.exception("Failed to process %s into %s", i.path, target_table)
            raise

    logger.info("create_bronze_layer_dbutils completed successfully.")
