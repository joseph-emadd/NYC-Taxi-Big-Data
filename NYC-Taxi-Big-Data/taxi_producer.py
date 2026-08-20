from pyspark.sql import SparkSession
from pyspark.sql.functions import rand
from kafka import KafkaProducer
import json
import time

# Start Spark
spark = SparkSession.builder \
    .appName("TaxiKafkaProducer") \
    .getOrCreate()

# Read clean data from HDFS
taxi = spark.read.parquet(
    "hdfs://localhost:9000/taxi/clean/yellow_tripdata_2026-05.parquet"
)

# Select 1000 random trips
trips = taxi.orderBy(rand()).limit(10000).collect()

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

# Send trips to Kafka
for i, trip in enumerate(trips):

    message = {
        "PULocationID": trip["PULocationID"],
        "pickup_hour": trip["pickup_hour"],
        "trip_distance": trip["trip_distance"],
        "total_amount": trip["total_amount"],
        "trip_duration_minutes": trip["trip_duration_minutes"]
    }

    producer.send("taxi_trips", value=message)

    print(f"Sent trip {i + 1}/10000:", message)

    # Simulate real-time
    time.sleep(0.1)

producer.flush()
producer.close()

print("Finished sending 10000 trips.")

spark.stop()
