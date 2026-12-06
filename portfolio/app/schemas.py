from pydantic import BaseModel, EmailStr

class PortfolioCreate(BaseModel):
    user_email: EmailStr

class PositionOut(BaseModel):
    ticker: str
    quantity: int

class PortfolioOut(BaseModel):
    user_email: EmailStr
    cash: float
    positions: list[PositionOut]