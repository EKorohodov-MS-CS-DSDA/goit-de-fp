import os
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json, struct, current_timestamp, avg, round
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from configs import kafka_config, jdbc_config, kafka_topics, spark_config

os.environ['PYSPARK_SUBMIT_ARGS'] = spark_config["PYSPARK_SUBMIT_ARGS"]

def get_spark_session():
    return (SparkSession.builder
            .appName("AthleteStreamProcessor")
            .config("spark.jars", spark_config["mysql_connector_jar"])
            .getOrCreate())

def read_and_clean_bio(spark):
    raw = spark.read.format("jdbc").options(
        url=jdbc_config["url"],
        driver="com.mysql.cj.jdbc.Driver",
        dbtable=jdbc_config["athlete_bio_table"],
        user=jdbc_config["user"],
        password=jdbc_config["password"]
    ).load()

    clean = raw.filter(
        col("height").isNotNull() &
        col("weight").isNotNull() &
        col("height").rlike("^[0-9]+(\\.[0-9]+)?$") &
        col("weight").rlike("^[0-9]+(\\.[0-9]+)?$")
    ).withColumn("height", col("height").cast(DoubleType())) \
     .withColumn("weight", col("weight").cast(DoubleType()))

    return clean.select("athlete_id", "height", "weight", "sex")

def read_kafka_events(spark):
    kafka_boot = kafka_config["bootstrap_servers"][0]
    raw = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", kafka_boot) \
        .option("kafka.security.protocol", kafka_config["security_protocol"]) \
        .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
        .option("kafka.sasl.jaas.config", kafka_config.get("kafka.sasl.jaas.config", "")) \
        .option("subscribe", kafka_topics["input_topic"]) \
        .option("startingOffsets", "earliest") \
        .load()
    return raw

def parse_events(kafka_raw):
    event_schema = StructType([
        StructField("athlete_id", IntegerType(), True),
        StructField("sport", StringType(), True),
        StructField("medal", StringType(), True),
        StructField("country_noc", StringType(), True)
    ])

    parsed = kafka_raw.selectExpr("CAST(value AS STRING) AS value_str") \
        .select(from_json(col("value_str"), event_schema).alias("data")) \
        .select("data.*")

    return parsed

def make_aggregates(joined_df):
    agg = joined_df.groupBy("sport", "medal", "sex", "country_noc").agg(
        round(avg("height").cast("float"), 2).alias("avg_height"),
        round(avg("weight").cast("float"), 2).alias("avg_weight")
    ).withColumn("calculation_time", current_timestamp())

    return agg

def write_batch(df, batch_id):
    # write to Kafka
    print(f"======== Writing batch {batch_id} ========")
    df.show(truncate=False)

    kafka_out = df.selectExpr("to_json(struct(*)) AS value")

    kafka_out.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0]) \
        .option("kafka.security.protocol", kafka_config["security_protocol"]) \
        .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
        .option("kafka.sasl.jaas.config", kafka_config.get("kafka.sasl.jaas.config", "")) \
        .option("topic", kafka_topics["output_topic"]) \
        .save()

    df.write \
      .format("jdbc") \
      .option("url", jdbc_config["url"]) \
      .option("driver", "com.mysql.cj.jdbc.Driver") \
      .option("dbtable", jdbc_config["output_table"]) \
      .option("user", jdbc_config["user"]) \
      .option("password", jdbc_config["password"]) \
      .mode("append") \
      .save()
      #.mode("overwrite") \ # Replace append with overwrite to update the whole table with each batch

    print(f"Batch {batch_id} written to Kafka and MySQL") 

def main():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    bio_df = read_and_clean_bio(spark)
    kafka_raw = read_kafka_events(spark)
    events_df = parse_events(kafka_raw)

    joined = events_df.join(bio_df, on="athlete_id", how="inner")

    agg_df = make_aggregates(joined)

    query = agg_df.writeStream \
        .foreachBatch(write_batch) \
        .option("checkpointLocation", spark_config["checkpoint_location"]) \
        .outputMode("complete") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()