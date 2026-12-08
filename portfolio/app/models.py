from sqlalchemy import Boolean, Float, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base

class Portfolio(Base):
    __tablename__ = "portfolios"

    user_email: Mapped[str] = mapped_column(String, primary_key=True)
    cash: Mapped[float] = mapped_column(Float, nullable=False)

class Position(Base):
    __tablename__ = "positions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_email: Mapped[str] = mapped_column(String, index=True, nullable=False)
    ticker: Mapped[str] = mapped_column(String, index=True, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)

    __table_args__ = (UniqueConstraint("user_email", "ticker"),)

class AppliedOrder(Base):
    __tablename__ = "applied_orders"

    order_id: Mapped[str] = mapped_column(String, primary_key=True)
    executed: Mapped[bool] = mapped_column(Boolean, nullable=False)
    reason: Mapped[str] = mapped_column(String, nullable=False)