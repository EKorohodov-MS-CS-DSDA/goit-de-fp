from kafka import KafkaConsumer
from configs import kafka_config, kafka_topics
import json

def consume_output():
    consumer = KafkaConsumer(
        kafka_topics['output_topic'],
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    print(f"Consuming messages from topic {kafka_topics['output_topic']}...\n")
    print("=" * 50)
    
    count = 0
    for message in consumer:
        print(f"Message #{count + 1}:")

        print(json.dumps(message.value, indent=2, ensure_ascii=False))
        print("-" * 50)
        
        count += 1
        if count >= 10: 
            break
            
    consumer.close()
    print("Done!")

if __name__ == "__main__":
    consume_output()