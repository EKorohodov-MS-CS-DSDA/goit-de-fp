from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType
from configs import kafka_config, kafka_topics
import sys

def delete_topics(topics):
    """Delete Kafka topics"""
    admin_client = KafkaAdminClient(
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"]
    )

    try:
        admin_client.delete_topics(topics=topics)
        for topic in topics:
            print(f"Topic '{topic}' successfully deleted (or queued for deletion)")
        
    except Exception as e:
        print(f"An error occurred while deleting topic: {e}")

    finally:
        admin_client.close()

def main():
    # Topics to delete
    topics_to_delete = [
        kafka_topics["input_topic"],
        kafka_topics["output_topic"]
    ]

    print(f"Attempting to delete topics: {topics_to_delete}")
    delete_topics(topics_to_delete)

if __name__ == "__main__":
    main()