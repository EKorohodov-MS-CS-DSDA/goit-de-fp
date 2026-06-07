from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config, kafka_topics

def create_kafka_topics():
    admin_client = KafkaAdminClient(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password']
    )

    new_topics = [
        NewTopic(
            name=kafka_topics['input_topic'], 
            num_partitions=3, 
            replication_factor=1
        ),
        NewTopic(
            name=kafka_topics['output_topic'], 
            num_partitions=3, 
            replication_factor=1
        )
    ]

    try:
        print("Attempting to create topics...")
        admin_client.create_topics(new_topics=new_topics, validate_only=False)
        print(f"Success! Created: {kafka_topics['input_topic']} and {kafka_topics['output_topic']}")
    except Exception as e:
        # If they already exist, it will throw a TopicAlreadyExistsError
        print(f"Notice: {e}")
    finally:
        admin_client.close()

if __name__ == "__main__":
    create_kafka_topics()