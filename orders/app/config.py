import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg://trading:password@db-orders:5432/orders",
)
USERS_SERVICE_URL = os.environ.get("USERS_SERVICE_URL", "http://users:8001")
MARKET_DATA_SERVICE_URL = os.environ.get("MARKET_DATA_SERVICE_URL", "http://market-data:8002")
PORTFOLIO_GRPC_TARGET = os.environ.get("PORTFOLIO_GRPC_TARGET", "portfolio:50051")