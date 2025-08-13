from kafka import KafkaConsumer
import json
import mysql.connector

# ------------------------
# 1. Connect to MySQL
# ------------------------
conn = mysql.connector.connect(
    host="127.0.0.1",       # use localhost or 127.0.0.1
    port=3307,            # docker-compose service name
    user="taxi_user",
    password="taxi_pass",
    database="nyc_taxi"
)
cursor = conn.cursor()

# Create table if it doesn't exist
cursor.execute("""
CREATE TABLE IF NOT EXISTS taxi_trips (
    VendorID INT,
    tpep_pickup_datetime DATETIME,
    tpep_dropoff_datetime DATETIME,
    passenger_count INT,
    trip_distance FLOAT,
    RatecodeID INT,
    store_and_fwd_flag VARCHAR(1),
    PULocationID INT,
    DOLocationID INT,
    payment_type INT,
    fare_amount FLOAT,
    extra FLOAT,
    mta_tax FLOAT,
    tip_amount FLOAT,
    tolls_amount FLOAT,
    improvement_surcharge FLOAT,
    total_amount FLOAT,
    congestion_surcharge FLOAT,
    Airport_fee FLOAT,
    cbd_congestion_fee FLOAT
)
""")
conn.commit()

# ------------------------
# 2. Set up Kafka Consumer
# ------------------------
consumer = KafkaConsumer(
    'nyc_taxi_trips',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='taxi-consumer-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Kafka Consumer started. Listening for messages...")

# ------------------------
# 3. Process messages and insert into MySQL
# ------------------------
for message in consumer:
    data = message.value
    # Insert into MySQL
    cursor.execute("""
    INSERT INTO taxi_trips (
        VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
        passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
        PULocationID, DOLocationID, payment_type, fare_amount, extra,
        mta_tax, tip_amount, tolls_amount, improvement_surcharge,
        total_amount, congestion_surcharge, Airport_fee, cbd_congestion_fee
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        data.get("VendorID"),
        data.get("tpep_pickup_datetime"),
        data.get("tpep_dropoff_datetime"),
        data.get("passenger_count"),
        data.get("trip_distance"),
        data.get("RatecodeID"),
        data.get("store_and_fwd_flag"),
        data.get("PULocationID"),
        data.get("DOLocationID"),
        data.get("payment_type"),
        data.get("fare_amount"),
        data.get("extra"),
        data.get("mta_tax"),
        data.get("tip_amount"),
        data.get("tolls_amount"),
        data.get("improvement_surcharge"),
        data.get("total_amount"),
        data.get("congestion_surcharge"),
        data.get("Airport_fee"),
        data.get("cbd_congestion_fee")
    ))
    conn.commit()
    print(f"Inserted trip: {data.get('tpep_pickup_datetime')}")

# Close connection when done
cursor.close()
conn.close()
