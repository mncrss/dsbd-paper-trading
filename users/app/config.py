import os

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///./users.db")
REPLY_DELAY = float(os.environ.get("REPLY_DELAY", "0"))