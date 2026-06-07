import os
from pyspark.sql import SparkSession
import requests


TABLES = ["athlete_bio", "athlete_event_results"]
URL = "https://ftp.goit.study/neoversity/"
LOCAL_DIR = "bronze"
def download_data(local_file_path):
    
    downloading_url = URL + local_file_path + ".csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url)

    # Check if the request was successful (status code 200)
    if response.status_code == 200:
        # Open the local file in write-binary mode and write the content of the response to it
        with open(local_file_path + ".csv", 'wb') as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {local_file_path}")
    else:
        exit(f"Failed to download the file. Status code: {response.status_code}")

def process():
    spark = SparkSession.builder.appName("landing_to_bronze").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    if not os.path.exists(LOCAL_DIR):
        os.makedirs(LOCAL_DIR)

    for table in TABLES:
        download_data(table)
        print(f"Reading {table}.csv into Spark DataFrame...")
        df = spark.read.csv(table + ".csv", header=True, inferSchema=True)

        parquet_path = LOCAL_DIR + "/" + table + ".parquet"
        df.write.mode("overwrite").parquet(parquet_path)
        
        print(f"First 5 rows of {table}:")
        df.show(5)
    
    spark.stop()

def main():
    process()
    spark = SparkSession.builder.appName("verify_bronze").getOrCreate()
    for table in TABLES:
        parquet_file = LOCAL_DIR + "/" + table + ".parquet"

        print(f"Reading {parquet_file} to verify...")
        df = spark.read.parquet(parquet_file)

        print("Schema:")
        df.printSchema()
        print("First 5 rows:")
        df.show(5)

if __name__ == "__main__":
    main()
    
