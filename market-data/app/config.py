import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg://trading:password@db-market-data:5432/market_data"
)
USERS_SERVICE_URL = os.environ.get("USERS_SERVICE_URL", "http://users:8001")
UPDATE_INTERVAL_MINUTES = int(os.environ.get("UPDATE_INTERVAL_MINUTES", "60"))