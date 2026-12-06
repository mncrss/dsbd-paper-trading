from pydantic import BaseModel, EmailStr, Field


class WatchlistIn(BaseModel):
    user_email: EmailStr
    ticker: str = Field(..., min_length=1, max_length=10)


class WatchlistOut(BaseModel):
    user_email: EmailStr
    ticker: str


class PriceOut(BaseModel):
    ticker: str
    last_date: str
    last_close: float
    avg_close: float
    days_used: int