from src.medallion_arc.create_bronze_layer import (
    create_bronze_layer,
    create_bronze_layer_dbutils,
)
from src.utils.dbutils_instance import get_dbutils
from src.utils.spark_connection import get_spark
from src.streaming.autoloader import stream_data
import truststore

truststore.inject_into_ssl()
spark = get_spark()
dbutils = get_dbutils()

r2_source_path = "r2://test-source-data@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/CSV/"
r2_bronze_path = "r2://test-bronze-data@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/"

r2_streaming_source_path = "r2://streaming-dataset@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/"
r2_streaming_metadata_path = "r2://streaming-metadata@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/"
r2_streaming_bronze_layer_path = "r2://streaming-bronze-layer@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/"

# create_bronze_layer(r2_source_path, r2_bronze_path, spark)
# create_bronze_layer_dbutils(source_path, spark, dbutils)
stream_data(r2_streaming_source_path, r2_streaming_bronze_layer_path, r2_streaming_metadata_path, spark)
