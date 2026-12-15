# NYC Taxi Big Data Project

## Project Overview

This project analyzes NYC Taxi Trip data using Big Data technologies for both batch processing and real-time stream processing.

The project uses the following technologies:

* Apache Hadoop / HDFS
* Apache Spark / PySpark
* Apache Kafka
* Apache Flink
* Streamlit
* Python
* Java

## Project Architecture

The project follows this general workflow:

**NYC Taxi Dataset → HDFS → Spark Preprocessing → Kafka → Flink → Streamlit Dashboard**

### Batch Processing

Apache Spark is used to:

* Read NYC Taxi data from HDFS.
* Perform data cleaning and preprocessing.
* Calculate trip duration.
* Analyze trips by hour and day.
* Analyze revenue.
* Analyze payment types.
* Analyze pickup locations.
* Generate a historical demand baseline.

The cleaned dataset is stored in HDFS.

#### Data cleaning results

| Step | Records |
| ---- | ------- |
| Original trips | 4,090,836 |
| Invalid trip distance | 113,031 |
| Invalid timestamps | 52,063 |
| Invalid fare amount | 17,182 |
| Invalid total amount | 15,545 |
| Invalid passenger count | 12,533 |
| **Removed in total** | **191,160 (4.7%)** |
| **Clean trips** | **3,899,676** |

A trip can fail more than one check, so the invalid counts add up to more than the total removed. The average trip in the clean data lasts about 19 minutes.

### Real-Time Processing

Kafka is used to simulate real-time taxi trip data.

Flink consumes taxi trips from Kafka and performs real-time processing, including:

* Taxi demand calculation by pickup location.
* One-minute demand windows.
* Basic anomaly detection for unusual trips.

### Dashboard

A Streamlit dashboard displays real-time taxi demand by NYC taxi zone.

The dashboard provides:

* Real-time trip demand.
* Active taxi zones.
* Highest-demand zones.
* Interactive NYC taxi zone map.
* Demand table by location.

## Project Files

* `NYC_Taxi_Spark_Preprocessing.ipynb` — Spark data preprocessing and analysis.
* `taxi_producer.py` — Sends taxi trip data to Kafka.
* `TaxiKafkaConsumer_Demand.java` — Flink real-time demand processing.
* `TaxiKafkaConsumer_Anomaly.java` — Flink anomaly detection.
* `app.py` — Streamlit real-time dashboard.

## Dataset

The project uses the NYC Taxi & Limousine Commission Trip Record Data.

The dataset is processed and stored in HDFS before being used for analysis and streaming.

## Technologies

| Technology | Purpose                       |
| ---------- | ----------------------------- |
| HDFS       | Distributed data storage      |
| Spark      | Batch processing and analysis |
| Kafka      | Real-time data streaming      |
| Flink      | Real-time stream processing   |
| Streamlit  | Real-time visualization       |
| Python     | Data processing and dashboard |
| Java       | Flink streaming applications  |

## Conclusion

The project demonstrates a complete Big Data pipeline combining batch processing, distributed storage, real-time streaming, stream processing, anomaly detection, and visualization.
