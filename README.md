# 🚕 NYC TaxiGuard – Real-Time Taxi Demand Analytics

A batch and real-time Big Data pipeline over **4.09M NYC yellow-taxi trips (May 2026)**. Spark cleans and analyzes the data in HDFS, Kafka and Flink compute live demand and flag anomalous trips, and a Streamlit dashboard shows demand on an interactive NYC taxi-zone map.

Final project of the Big Data internship at the **National Telecommunication Institute (NTI), Cairo** (Aug–Sep 2026). I led the project team.

<!-- Add a dashboard screenshot here: save it as docs/dashboard.png, then replace this comment with:
![Streamlit dashboard](docs/dashboard.png) -->

## Problem

Taxi demand in New York changes by the hour and by neighborhood. Historical analysis shows the usual patterns, but drivers and dispatchers also need to see **where demand is right now** and catch **trips that look wrong** (impossible distances or durations) as they happen. This project builds both sides: a batch layer for historical analysis and a streaming layer for live monitoring.

## Architecture

```mermaid
flowchart LR
    A[NYC TLC trip data<br/>Parquet, May 2026] --> B[(HDFS<br/>raw)]
    B --> C[Spark / PySpark<br/>cleaning + analysis]
    C --> D[(HDFS<br/>clean data + demand baseline)]
    D --> E[Python Kafka producer<br/>replays trips]
    E -->|topic: taxi_trips| F[Flink job: demand<br/>1-minute windows per zone]
    E -->|topic: taxi_trips| G[Flink job: anomaly detection]
    F -->|topic: taxi_demand| H[Streamlit dashboard<br/>live NYC zone map]
    G --> I[Anomaly alerts<br/>console output]
```

| Layer | Technology | What it does |
|---|---|---|
| Storage | HDFS | Stores the raw data, the clean data and the demand baseline as Parquet |
| Batch | Spark 3 / PySpark, Spark SQL | Cleans the data, adds features, runs the historical analysis |
| Messaging | Kafka | Carries trips (`taxi_trips`) and live demand (`taxi_demand`) |
| Streaming | Flink (Java) | Counts demand per zone in 1-minute windows and flags anomalous trips |
| Dashboard | Streamlit, pydeck, pyshp, pyproj | Live metrics and a color-coded map of the 263 NYC taxi zones |

## Dataset

- **Source:** [NYC Taxi & Limousine Commission Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), yellow taxis, **May 2026**
- **Size:** 4,090,836 trips, 20 columns (pickup/drop-off times, locations, distance, fares, payment type, …)
- **Zones:** the TLC taxi-zone shapefile, used to draw the map

## Batch layer: cleaning

| Check | Invalid trips |
|---|---|
| Trip distance ≤ 0 | 113,031 |
| Drop-off not after pickup | 52,063 |
| Fare amount ≤ 0 | 17,182 |
| Total amount ≤ 0 | 15,545 |
| Passenger count = 0 | 12,533 |
| **Removed in total** | **191,160 (4.7%)** |

A trip can fail more than one check, so the rows add up to more than the total removed. A second filter keeps trips that last between 0 and 300 minutes, leaving **3,898,713 clean trips** with an average duration of about **19 minutes**.

New features: `trip_duration_minutes`, `pickup_hour`, `day_of_week`, `is_peak_hour` (16:00–22:00) and `distance_category`.

## Batch layer: findings

- **Evening is the busiest time.** The top pickup hours are 20:00, 19:00 and 17:00; the quietest is 06:00. The 16:00–22:00 peak window holds **42%** of all trips.
- **Saturday is the busiest day** (661,819 trips) and Monday the quietest (415,356).
- **Most trips are short.** About **80%** are under 5 miles; 2.01M trips are under 2 miles.
- **Credit card dominates.** It accounts for 68% of trips and about $80.9M of the $119.2M total revenue.
- **The busiest zone is not the top earner.** Zone 237 has the most pickups (190,072), while zone 132 brings in the most revenue from fewer, longer trips.
- **Demand baseline.** A Spark SQL query counts trips per pickup zone and hour and saves the result to HDFS as the historical baseline for live demand.

## Streaming layer

- **Producer (`taxi_producer.py`):** reads 10,000 random clean trips from HDFS and sends them to the `taxi_trips` topic, one every 0.1 s (about 10 trips per second), to simulate a live feed.
- **Demand job (`TaxiKafkaConsumer_Demand.java`):** groups trips by pickup zone, counts them in **1-minute windows** and writes `zone,count` to the `taxi_demand` topic.
- **Anomaly job (`TaxiKafkaConsumer_Anomaly.java`):** flags trips with a distance over 100 miles, a duration over 300 minutes, or a duration under 1 minute for a non-zero distance.
- **Dashboard (`app.py`):** reads `taxi_demand` and shows live trips, active zones and the highest zone demand, plus a map where each zone is colored by its share of the current peak.

## How to run

Tested on a single Linux machine with Hadoop, Kafka and Flink running locally.

**Prerequisites:** Java 8+, Hadoop (HDFS on `localhost:9000`), Spark 3, Kafka (`localhost:9092`), Flink 1.x with the Kafka connector, Python 3 with:

```bash
pip install pyspark kafka-python streamlit pandas pydeck pyshp pyproj
```

**1. Load the data into HDFS**

```bash
hdfs dfs -mkdir -p /taxi/raw_snappy
hdfs dfs -put yellow_tripdata_2026-05.parquet /taxi/raw_snappy/yellow_tripdata_2026-05-snappy.parquet
```

**2. Run the batch layer:** open `NYC_Taxi_Spark_Preprocessing.ipynb` and run all cells. It writes the clean data to `/taxi/clean/` and the baseline to `/taxi/baseline/demand`.

**3. Create the Kafka topics**

```bash
kafka-topics.sh --create --topic taxi_trips  --bootstrap-server localhost:9092
kafka-topics.sh --create --topic taxi_demand --bootstrap-server localhost:9092
```

**4. Start the Flink jobs:** build the two Java classes into a jar with the Flink Kafka connector, then:

```bash
flink run -c TaxiKafkaConsumer_Demand  taxiguard.jar
flink run -c TaxiKafkaConsumer_Anomaly taxiguard.jar
```

**5. Start the dashboard:** download the [TLC taxi-zone shapefile](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), set its path in `load_zones()` inside `app.py`, then:

```bash
streamlit run app.py
```

**6. Start the live feed**

```bash
spark-submit taxi_producer.py
```

## Project files

| File | Description |
|---|---|
| `NYC_Taxi_Spark_Preprocessing.ipynb` | Batch layer: loading, cleaning, features, analysis and charts, demand baseline |
| `taxi_producer.py` | Kafka producer that replays clean trips from HDFS |
| `TaxiKafkaConsumer_Demand.java` | Flink job: per-zone demand in 1-minute windows |
| `TaxiKafkaConsumer_Anomaly.java` | Flink job: rule-based anomaly detection |
| `app.py` | Streamlit real-time dashboard with the NYC zone map |

## Next steps

- Compare live demand with the historical baseline to flag unusual spikes per zone
- Send anomalies to their own Kafka topic and show them on the dashboard
- Package the whole stack with Docker Compose so it starts with one command

## Tech

HDFS · Apache Spark (PySpark, Spark SQL) · Apache Kafka · Apache Flink (Java) · Streamlit · pydeck · Python · Linux
