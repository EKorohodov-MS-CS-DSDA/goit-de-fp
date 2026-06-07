import os
from configs import kafka_config, jdbc_config, kafka_topics, spark_config
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, struct, to_json
import json
import uuid
import time
import random

os.environ['PYSPARK_SUBMIT_ARGS'] =  spark_config["PYSPARK_SUBMIT_ARGS"]

def get_producer():
    return KafkaProducer(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

def read_event_results():
    spark = SparkSession.builder \
        .config("spark.jars", spark_config['mysql_connector_jar']) \
        .appName("JDBCToKafka") \
        .getOrCreate()

    return spark.read.format('jdbc').options(
        url=jdbc_config['url'],
        driver='com.mysql.cj.jdbc.Driver',
        dbtable=jdbc_config['athlete_event_results_table'],
        user=jdbc_config['user'],
        password=jdbc_config['password']
    ).load()

def write_to_kafka(df):
    kafka_df = df.selectExpr(
        "CAST(athlete_id AS STRING) AS key",
        "to_json(struct(*)) AS value"
    )
    
    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0]) \
        .option("kafka.security.protocol", kafka_config["security_protocol"]) \
        .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
        .option("kafka.sasl.jaas.config", kafka_config["kafka.sasl.jaas.config"]) \
        .option("topic", kafka_topics["input_topic"]) \
        .save()

def main():
    df = read_event_results()
    write_to_kafka(df)

if __name__ == "__main__":
    main()