from kafka import KafkaConsumer
import json

# ------------------------
# 1. Set up Kafka Consumer
# ------------------------
consumer = KafkaConsumer(
    'nyc_taxi_trips',                # Your topic
    bootstrap_servers=['localhost:9092'],  # Kafka broker
    auto_offset_reset='earliest',    # Read from beginning
    enable_auto_commit=True,
    group_id='taxi-consumer-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Kafka Consumer started. Listening for messages...")

# ------------------------
# 2. Process messages
# ------------------------
for message in consumer:
    data = message.value
    print("Consumed message:")
    for key, value in data.items():
        print(f"{key}: {value}")
    print("-" * 50)
