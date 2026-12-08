from datetime import datetime
from typing import Literal

from pydantic import BaseModel, EmailStr, Field

class OrderIn(BaseModel):
    user_email: EmailStr
    ticker: str
    side: Literal["BUY", "SELL"]
    quantity: int = Field(gt=0)

class OrderOut(BaseModel):
    id: int
    user_email: str
    ticker: str
    side: str
    quantity: int
    price: float
    price_date: str
    status: str
    reason: str
    created_at: datetime

    model_config = {"from_attributes": True}