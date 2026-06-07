kafka_config = {
    "bootstrap_servers": ['77.81.230.104:9092'],
    "username": 'admin',
    "password": 'VawEzo1ikLtrA8Ug8THa',
    "security_protocol": 'SASL_PLAINTEXT',
    "sasl_mechanism": 'PLAIN',

    "kafka.sasl.jaas.config": 'org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="VawEzo1ikLtrA8Ug8THa";'
}

jdbc_config = {
    "url": "jdbc:mysql://217.61.57.46:3306/olympic_dataset",
    "user": "neo_data_admin",
    "password": "Proyahaxuqithab9oplp",

    "athlete_bio_table": "athlete_bio",
    "athlete_event_results_table": "athlete_event_results",
    "output_table": "athlete_event_results_aggregates_ek_1"
}

kafka_topics = {
    "input_topic": "athlete_event_results_ek_1",
    "output_topic": "athlete_event_results_aggregates_ek_1"
}

spark_config = {
    "mysql_connector_jar": "mysql-connector-j-8.0.32.jar",
    "checkpoint_location": "./checkpoints/athlete_event_results",

    "PYSPARK_SUBMIT_ARGS": "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell"
}