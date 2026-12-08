import logging
import time

from fastapi import Depends, FastAPI, HTTPException
import grpc
import httpx
from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from app import portfolio_pb2, portfolio_pb2_grpc
from app.config import (
    MARKET_DATA_SERVICE_URL,
    PORTFOLIO_GRPC_TARGET,
    USERS_SERVICE_URL,
)
from app.db import Base, engine, get_session
from app.models import Order
from app.schemas import OrderIn, OrderOut

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("orders")

Base.metadata.create_all(engine)

app = FastAPI(title="orders")

def verify_user_exists(email):
    response = httpx.get(f"{USERS_SERVICE_URL}/users/{email}", timeout=5.0)
    if response.status_code == 404:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Errore servizio users")


def get_current_price(ticker):
    response = httpx.get(f"{MARKET_DATA_SERVICE_URL}/prices/{ticker}", timeout=10.0)
    if response.status_code == 404:
        raise HTTPException(status_code=404, detail="Ticker non trovato su market-data")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Errore servizio market-data")
    data = response.json()
    return float(data["last_close"]), str(data["last_date"])


def apply_order_grpc(order_id: str, user_email: str, ticker: str, side: str, quantity: int, price: float):
    for attempt in range(3):
        try:
            with grpc.insecure_channel(PORTFOLIO_GRPC_TARGET) as channel:
                stub = portfolio_pb2_grpc.PortfolioServiceStub(channel)
                request = portfolio_pb2.OrderRequest(
                    order_id=order_id,
                    user_email=user_email,
                    ticker=ticker,
                    side=side,
                    quantity=quantity,
                    price=price,
                )
                return stub.ApplyOrder(request, timeout=5.0)
        except grpc.RpcError as exc:
            logger.warning("Tentativo gRPC %s/3 fallito verso portfolio: %s", attempt + 1, exc)
            if attempt < 2:
                time.sleep(0.5)
            else:
                raise

@app.post("/orders", response_model=OrderOut, status_code=201)
def create_order(data: OrderIn, session: Session = Depends(get_session)):
    ticker = data.ticker.upper().strip()
    verify_user_exists(data.user_email)
    price, price_date = get_current_price(ticker)

    order = Order(
        user_email=data.user_email,
        ticker=ticker,
        side=data.side,
        quantity=data.quantity,
        price=price,
        price_date=price_date,
        status="PENDING",
    )
    session.add(order)
    session.commit()

    try:
        grpc_res = apply_order_grpc(
            order_id=str(order.id),
            user_email=data.user_email,
            ticker=ticker,
            side=data.side,
            quantity=data.quantity,
            price=price,
        )
    except grpc.RpcError as exc:
        logger.error("Errore gRPC verso portfolio: %s", exc)
        raise HTTPException(status_code=502, detail="Servizio portfolio non raggiungibile")

    order.status = "EXECUTED" if grpc_res.executed else "REJECTED"
    order.reason = grpc_res.reason
    session.commit()
    return order

@app.get("/orders/{email}", response_model=list[OrderOut])
def get_user_orders(email: str, session: Session = Depends(get_session)):
    verify_user_exists(email)
    return session.scalars(select(Order).where(Order.user_email == email).order_by(desc(Order.id))).all()


@app.get("/orders/detail/{order_id}", response_model=OrderOut)
def get_order_by_id(order_id: int, session: Session = Depends(get_session)):
    order = session.scalar(select(Order).where(Order.id == order_id))
    if not order:
        raise HTTPException(status_code=404, detail="Ordine non trovato")
    return order