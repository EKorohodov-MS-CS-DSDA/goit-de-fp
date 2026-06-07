from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

import os
import re

DATA_DIR = "bronze"
TABLES = ["athlete_bio", "athlete_event_results"]
LOCAL_DIR = "silver"

def clean_text(text):
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))

def process():
    spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    clean_text_udf = udf(clean_text, StringType())

    if not os.path.exists(LOCAL_DIR):
        os.makedirs(LOCAL_DIR)

    for table in TABLES:
        bronze_file = DATA_DIR + "/" + table + ".parquet"
        print(f"Reading {bronze_file} into Spark DataFrame...")
        df = spark.read.parquet(bronze_file)
        for col_name, dtype in df.dtypes:
            if dtype == "string":
                df = df.withColumn(col_name, clean_text_udf(df[col_name]))
        df = df.dropDuplicates()
        df.write.mode("overwrite").parquet(LOCAL_DIR + "/" + table + ".parquet")
        
        print(f"First 5 rows of {table}:")
        df.show(5)
    
    spark.stop()

def main():
    process()
    spark = SparkSession.builder.appName("verify_silver").getOrCreate()
    for table in TABLES:
        silver_file = LOCAL_DIR + "/" + table + ".parquet"
        print(f"Reading {silver_file} to verify...")
        df = spark.read.parquet(silver_file)
        print("Schema:")
        df.printSchema()
        print("First 5 rows:")
        df.show(5)

if __name__ == "__main__":
    main()