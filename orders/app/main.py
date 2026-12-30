import json
import logging
import threading
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException
import httpx
from kafka import KafkaConsumer, KafkaProducer
from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from app.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    MARKET_DATA_SERVICE_URL,
    ORDERS_CONSUMER_GROUP,
    ORDERS_TOPIC,
    RESULTS_TOPIC,
    USERS_SERVICE_URL,
)
from app.db import Base, SessionLocal, engine, get_session
from app.models import Order, OutboxEvent
from app.schemas import OrderIn, OrderOut

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("orders")

Base.metadata.create_all(engine)

stop_event = threading.Event()


def outbox_publisher_worker():
    producer = None
    while not stop_event.is_set():
        if producer is None:
            try:
                producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    key_serializer=lambda k: k.encode("utf-8"),
                    value_serializer=lambda v: v.encode("utf-8"),
                    acks="all",
                    retries=3,
                )
                logger.info("KafkaProducer connesso a %s", KAFKA_BOOTSTRAP_SERVERS)
            except Exception as exc:
                logger.warning("KafkaProducer non pronto (%s), riprovo tra 3s...", exc)
                stop_event.wait(3.0)
                continue

        try:
            with SessionLocal() as session:
                events = session.scalars(
                    select(OutboxEvent)
                    .where(OutboxEvent.published.is_(False))
                    .order_by(OutboxEvent.id)
                    .limit(20)
                ).all()

                for ev in events:
                    future = producer.send(ev.topic, key=ev.key, value=ev.payload)
                    future.get(timeout=5)
                    ev.published = True
                    session.commit()
                    logger.info("Outbox event %s pubblicato su %s", ev.id, ev.topic)
        except Exception as exc:
            logger.error("Errore invio outbox su Kafka: %s", exc)
            try:
                producer.close()
            except Exception:
                pass
            producer = None
            stop_event.wait(2.0)
            continue

        stop_event.wait(0.5)

    if producer is not None:
        producer.close()


def results_consumer_worker():
    consumer = None
    while not stop_event.is_set():
        if consumer is None:
            try:
                consumer = KafkaConsumer(
                    RESULTS_TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    group_id=ORDERS_CONSUMER_GROUP,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                    key_deserializer=lambda k: k.decode("utf-8") if k else None,
                    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                    consumer_timeout_ms=1000,
                )
                logger.info("KafkaConsumer in ascolto su %s", RESULTS_TOPIC)
            except Exception as exc:
                logger.warning("KafkaConsumer non pronto (%s), riprovo tra 3s...", exc)
                stop_event.wait(3.0)
                continue

        try:
            for msg in consumer:
                if stop_event.is_set():
                    break
                data = msg.value
                order_id = int(data["order_id"])
                status = data["status"]
                reason = data.get("reason", "")

                with SessionLocal() as session:
                    order = session.scalar(select(Order).where(Order.id == order_id))
                    if order and order.status == "PENDING":
                        order.status = status
                        order.reason = reason
                        session.commit()
                        logger.info("Ordine %s aggiornato a %s", order_id, status)

                consumer.commit()
        except Exception as exc:
            logger.error("Errore consumer Kafka su %s: %s", RESULTS_TOPIC, exc)
            try:
                consumer.close()
            except Exception:
                pass
            consumer = None
            stop_event.wait(2.0)

    if consumer is not None:
        consumer.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    stop_event.clear()
    t_outbox = threading.Thread(target=outbox_publisher_worker, daemon=True)
    t_consumer = threading.Thread(target=results_consumer_worker, daemon=True)
    t_outbox.start()
    t_consumer.start()
    yield
    stop_event.set()
    t_outbox.join(timeout=5)
    t_consumer.join(timeout=5)


app = FastAPI(title="orders", lifespan=lifespan)


def verify_user_exists(email: str):
    try:
        response = httpx.get(f"{USERS_SERVICE_URL}/users/{email}", timeout=5.0)
    except httpx.RequestError as exc:
        raise HTTPException(status_code=503, detail=f"Servizio users non raggiungibile: {exc}")
    if response.status_code == 404:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Errore servizio users")


def get_current_price(ticker: str):
    response = httpx.get(f"{MARKET_DATA_SERVICE_URL}/prices/{ticker}", timeout=10.0)
    if response.status_code == 404:
        raise HTTPException(status_code=404, detail="Ticker non trovato su market-data")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Errore servizio market-data")
    data = response.json()
    return float(data["last_close"]), str(data["last_date"])


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/orders", response_model=OrderOut, status_code=202)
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
    session.flush()

    event_payload = json.dumps({
        "order_id": str(order.id),
        "user_email": data.user_email,
        "ticker": ticker,
        "side": data.side,
        "quantity": data.quantity,
        "price": price,
    })
    outbox = OutboxEvent(
        topic=ORDERS_TOPIC,
        key=data.user_email,
        payload=event_payload,
        published=False,
    )
    session.add(outbox)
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
