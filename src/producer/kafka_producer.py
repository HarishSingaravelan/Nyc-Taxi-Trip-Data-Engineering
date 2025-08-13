from pyspark.sql import SparkSession
from kafka import KafkaProducer
import json
import time
import datetime

# ------------------------
# 1. Start Spark Session
# ------------------------
spark = SparkSession.builder \
    .appName("NYC Taxi Kafka Producer") \
    .config("spark.python.worker.reuse", "true") \
    .config("spark.executor.heartbeatInterval", "60s") \
    .config("spark.network.timeout", "300s") \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()

# ------------------------
# 2. Read Parquet File
# ------------------------
parquet_file = "data/yellow_tripdata_2025-01.parquet"
df = spark.read.parquet(parquet_file)
df.count() # to force it to load


# ------------------------
# 3. Set up Kafka Producer
# ------------------------
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = 'nyc_taxi_trips'
# ------------------------
# 4. Send rows to Kafka
# ------------------------
for row in df.toLocalIterator():
    row_dict = row.asDict()

    # Convert datetime columns to string
    for key, value in row_dict.items():
        if isinstance(value, (datetime.datetime, datetime.date)):
            row_dict[key] = value.isoformat()  # or str(value)

    producer.send(topic_name, value=row_dict)
    print(json.dumps(row_dict))
    time.sleep(0.4)
# ------------------------
# 5. Flush and close
# ------------------------
producer.flush()
producer.close()
spark.stop()

print("Finished sending messages to Kafka!")
