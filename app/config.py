import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DSN = os.getenv("DATABASE_URL", "postgresql://finance:finance@localhost:5432/finance")
TOPIC = os.getenv("EVENT_TOPIC", "financial.transactions")
DLQ = os.getenv("DLQ_TOPIC", "financial.dlq")
