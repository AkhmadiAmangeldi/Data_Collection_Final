# CryptoStream: End-to-End CoinCap Pro Data Pipeline

## Project Overview
This project is a comprehensive data engineering pipeline designed to collect, process, and analyze high-frequency cryptocurrency market data. Utilizing **Apache Airflow** for orchestration and **Apache Kafka** for message decoupling, the system transforms raw data from the **CoinCap Pro API (v3)** into actionable analytical insights stored in a **SQLite** database. 

The pipeline is fully containerized using **Docker**, ensuring consistency across different environments.

## Architecture
The system consists of three distinct stages (DAGs):
*   **Job 1 (Ingestion):** A pseudo-streaming job that fetches real-time assets from CoinCap Pro and pushes raw JSON to a Kafka topic.
*   **Job 2 (Cleaning & Storage):** An hourly batch job that consumes Kafka messages, cleans the data using Pandas (type casting, null handling), and stores it in the `events` table.
*   **Job 3 (Analytics):** A daily batch job that aggregates data from the `events` table to compute daily Min/Max/Avg prices, stored in the `daily_summary` table.

## Tech Stack
*   **Orchestration:** Apache Airflow
*   **Streaming/Messaging:** Apache Kafka & Zookeeper
*   **API:** CoinCap Pro V3 (REST)
*   **Processing:** Python (Pandas, Confluent-Kafka)
*   **Storage:** SQLite (Analytics) & Postgres (Airflow Metadata)
*   **Infrastructure:** Docker & Docker Compose

## Repository Structure
```
project/
├── airflow/
│   └── dags/               # Airflow DAG definitions (Job 1, 2, 3)
├── src/
│   ├── job1_producer.py    # API to Kafka logic
│   ├── job2_cleaner.py     # Kafka to SQLite logic
│   ├── job3_analytics.py   # Analytical aggregation logic
│   ├── db_utils.py         # Database initialization
│   ├── config.py           # API keys and environment settings
│   └── __init__.py
├── data/
│   └── app.db              # SQLite Database (generated)
├── Dockerfile              # Custom Airflow image with dependencies
├── docker-compose.yml      # Container orchestration
├── requirements.txt        # Python dependencies
└── README.md
```
## Getting Started
### 1. Prerequisites
Docker Desktop installed (Windows/Linux/Mac).
Minimum 4GB RAM allocated to Docker.
### 2. Installation & Setup
Clone the repository and navigate to the project folder:
```
git clone https://github.com/AkhmadiAmangeldi/Data_Collection_Final.git
cd Data_Collection_Final
```
Start the environment:
```
docker-compose up --build -d
```

### 3. Accessing Airflow
Once the containers are running, access the Airflow UI:
URL: http://localhost:8080
Username: airflow
Password: airflow
Note: If the login fails, run the following command in your terminal to create the user:
```
docker exec -it dcg_final-airflow-webserver-1 airflow users create --username airflow --firstname admin --lastname admin --role Admin --email admin@example.com --password airflow
```
## Data Pipeline Details
### Storage Schema
*   events table: Stores granular, cleaned data (id, symbol, price_usd, change_24h, timestamp).
*   daily_summary table: Stores daily aggregates (date, symbol, avg_price, max_price, min_price, total_records).
### Data Cleaning Rules
* Conversion of API string values to numeric floats.
* Validation of JSON structures to prevent pipeline crashes.
* Filtering of null or malformed price records.
* Timestamp enrichment for data auditability.
## Troubleshooting
* DNS Issues: On Windows/WSL2, if the API is unreachable, ensure the extra_hosts or dns settings are configured in docker-compose.yml.
* Kafka Readiness: Job 2 may fail if Kafka is still booting up; simply trigger the DAG again once Kafka is healthy in Docker Desktop.
* Memory: If Airflow components crash, increase the memory limit in Docker Desktop settings to 4GB or higher.
## Team Members
* Amangeldi Akhmadi
* Amalbek Dinmukhamed
* Bekmurat Nurlybek