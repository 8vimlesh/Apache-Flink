import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_EXTERNAL = os.getenv("KAFKA_BOOTSTRAP_EXTERNAL", "localhost:29092")
KAFKA_BOOTSTRAP_INTERNAL = os.getenv("KAFKA_BOOTSTRAP_INTERNAL", "kafka:9092")

TOPICS = {
    "orders_raw": os.getenv("KAFKA_TOPIC_ORDERS", "orders_raw"),
    "payments_raw": os.getenv("KAFKA_TOPIC_PAYMENTS", "payments_raw"),
    "orders_processed": os.getenv("KAFKA_TOPIC_PROCESSED", "orders_processed"),
    "orders_rejected": os.getenv("KAFKA_TOPIC_REJECTED", "orders_rejected"),
}

PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "ecommerce_db"),
    "user": os.getenv("POSTGRES_USER", "ecommerce_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "ecommerce_pass"),
}

FLINK_PARALLELISM = int(os.getenv("FLINK_PARALLELISM", "3"))
FLINK_CHECKPOINT_INTERVAL_MS = int(os.getenv("FLINK_CHECKPOINT_INTERVAL_MS", "15000"))
FLINK_CHECKPOINT_DIR = os.getenv("FLINK_CHECKPOINT_DIR", "file:///opt/flink/checkpoints")
