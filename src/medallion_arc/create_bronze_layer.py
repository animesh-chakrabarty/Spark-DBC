
def create_bronze_layer(source_path, bronze_path, spark):
    files = spark.sql(f"LIST '{source_path}'").collect()

    for file in files:
        if file.size == 0 or not file.name.lower().endswith(".csv"):
            continue

        df = spark.read.format("csv") \
            .option("header", True) \
            .option("inferSchema", True) \
            .load(file.path)

        table_name = file.name.split(".")[0]
        table_path = f"{bronze_path}/{table_name}"

        df.write.format("delta") \
            .mode("append") \
            .option("path", table_path)\
            .saveAsTable(f"demo.bronze.{table_name}")

        print(
            f"Data sourcing complete: "
            f"{file.path} -> demo.bronze.{table_name}"
        )



def create_bronze_layer_dbutils(source_path, spark, dbutils):
    for i in dbutils.fs.ls(source_path):
        df = spark.read.format("csv")\
            .option("header", True)\
            .option("inferSchema", True)\
            .load(i.path)

        table_name = i.name.split(".")[0]
        df.write.format("delta")\
            .mode("append")\
            .saveAsTable(f"demo.bronze.{table_name}")

        print(f"data sourcing complete: source layer -> bronze layer : {i.path} -> demo.bronze.{table_name}")
