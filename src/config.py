# src/config.py
API_KEY = "f5c390f647e50e205331b3e7421cb7429e11c41264eef9a38212fa6541bd379f"
HEADERS = {"Authorization": f"Bearer {API_KEY}"}
DB_PATH = "/opt/airflow/data/app.db"
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092" # Keep this as is
KAFKA_TOPIC = "crypto_raw"