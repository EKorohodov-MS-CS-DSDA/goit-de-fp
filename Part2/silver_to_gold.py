from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, regexp_replace, trim, avg, current_timestamp, round
import os

DATA_DIR = "silver"
TABLES = ["athlete_bio", "athlete_event_results"]
LOCAL_DIR = "gold"

def process():
    spark = SparkSession.builder.appName("silver_to_gold").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    if not os.path.exists(LOCAL_DIR):
        os.makedirs(LOCAL_DIR)

    if not os.path.exists(DATA_DIR) or not os.path.isdir(DATA_DIR):
        exit(f"Data directory {DATA_DIR} does not exist. Please check the path.")

    # Читаємо обидві таблиці з папки silver
    athlete_bio = spark.read.parquet(DATA_DIR + "/athlete_bio.parquet")
    athlete_event_results = spark.read.parquet(DATA_DIR + "/athlete_event_results.parquet")

    athlete_bio = athlete_bio.withColumnRenamed("country_noc", "bio_country_noc")
    athlete_event_results = athlete_event_results.withColumnRenamed("country_noc", "results_country_noc")

    joined_df = athlete_bio.join(athlete_event_results, "athlete_id", "inner")
    joined_df = joined_df.withColumn("country_noc", col("bio_country_noc")).drop("bio_country_noc", "results_country_noc")

    result_df = joined_df.groupBy("sport", "medal", "sex", "country_noc") \
        .agg(round(avg(col("weight").cast("float")), 2).alias("avg_weight"),
             round(avg(col("height").cast("float")), 2).alias("avg_height"),
             current_timestamp().alias("current_timestamp"))

    result_df.write.mode("overwrite").parquet(LOCAL_DIR + "/avg_stats.parquet")

    print(f"First 5 rows:")
    result_df.show(5)

    spark.stop()

def main():
    process()
    spark = SparkSession.builder.appName("verify_gold").getOrCreate()
    gold_file = LOCAL_DIR + "/avg_stats.parquet"
    print(f"Reading {gold_file} to verify...")
    df = spark.read.parquet(gold_file)
    print("Schema:")
    df.printSchema()
    print("First 5 rows:")
    df.show(5)

if __name__ == "__main__":
    main()
