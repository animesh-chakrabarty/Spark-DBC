import time

# import truststore
from src.streaming.autoloader import stream_data
from src.utils.logger import setup_logger
from src.utils.spark_connection import get_spark

logger = setup_logger("main")


def main():
    logger.info("=" * 60)
    logger.info("Starting local pipeline execution via main.py")
    logger.info("=" * 60)

    logger.info("Injecting truststore into SSL...")
    # truststore.inject_into_ssl()

    spark = get_spark()

    r2_streaming_source_path = "r2://streaming-dataset@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/"
    r2_streaming_metadata_path = "r2://streaming-metadata@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/"
    r2_streaming_bronze_layer_path = "r2://streaming-bronze-layer@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/"

    start_time = time.time()
    try:
        logger.info("Triggering stream_data autoloader pipeline...")
        stream_data(
            r2_streaming_source_path,
            r2_streaming_bronze_layer_path,
            r2_streaming_metadata_path,
            spark,
        )
        total_time = time.time() - start_time
        logger.info("=" * 60)
        logger.info("Local pipeline run completed successfully in %.2fs", total_time)
        logger.info("=" * 60)
    except Exception:
        logger.exception("Local pipeline execution failed")
        raise


if __name__ == "__main__":
    main()
