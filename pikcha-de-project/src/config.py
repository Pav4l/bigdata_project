import os
from dotenv import load_dotenv

load_dotenv()

# MongoDB
MONGO_HOST = os.getenv("MONGO_HOST", "mongo")
MONGO_PORT = int(os.getenv("MONGO_PORT", 27017))
MONGO_DB = os.getenv("MONGO_DB", "pikcha")
MONGO_URI = f"mongodb://{MONGO_HOST}:{MONGO_PORT}/"

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "pikcha_events_raw")

# ClickHouse
CH_HOST = os.getenv("CH_HOST", "clickhouse")
CH_PORT = int(os.getenv("CH_PORT", 8123))
CH_USER = os.getenv("CH_USER", "default")
CH_PASSWORD = os.getenv("CH_PASSWORD", "")
CH_DB = os.getenv("CH_DB", "pikcha")

# MinIO / S3
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "pikcha-bucket")

# Generator
GENERATE_USERS = int(os.getenv("GENERATE_USERS", 200))
GENERATE_EVENTS_PER_USER = int(os.getenv("GENERATE_EVENTS_PER_USER", 5))
GENERATE_DAYS = int(os.getenv("GENERATE_DAYS", 7))