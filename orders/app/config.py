import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg://trading:password@db-orders:5432/orders",
)
USERS_SERVICE_URL = os.environ.get("USERS_SERVICE_URL", "http://users:8001")
MARKET_DATA_SERVICE_URL = os.environ.get("MARKET_DATA_SERVICE_URL", "http://market-data:8002")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ORDERS_TOPIC = os.environ.get("ORDERS_TOPIC", "orders.created")
RESULTS_TOPIC = os.environ.get("RESULTS_TOPIC", "orders.results")
ORDERS_CONSUMER_GROUP = os.environ.get("ORDERS_CONSUMER_GROUP", "orders-results-group")

CB_FAILURE_THRESHOLD = int(os.environ.get("CB_FAILURE_THRESHOLD", "3"))
CB_RECOVERY_TIMEOUT = float(os.environ.get("CB_RECOVERY_TIMEOUT", "30"))