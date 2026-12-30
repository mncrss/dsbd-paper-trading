import logging
import time
import json
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import Depends, FastAPI, HTTPException, Response
import httpx
from sqlalchemy import desc, select
from sqlalchemy.orm import Session
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from kafka import KafkaConsumer, KafkaProducer

from app.circuit_breaker import CircuitBreaker, CircuitBreakerOpenException
from app.config import (
    MARKET_DATA_SERVICE_URL,
    USERS_SERVICE_URL,
    CB_FAILURE_THRESHOLD,
    CB_RECOVERY_TIMEOUT,
    KAFKA_BOOTSTRAP_SERVERS,
    ORDERS_CONSUMER_GROUP,
    ORDERS_TOPIC,
    RESULTS_TOPIC,
)
from app.db import Base, engine, get_session, SessionLocal
from app.models import Order, OutboxEvent
from app.schemas import OrderIn, OrderOut
from app.metrics import ORDER_LATENCY_SECONDS, ORDERS_BY_STATUS

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("orders")

Base.metadata.create_all(engine)

market_data_cb = CircuitBreaker(
    service="orders",
    target="market-data",
    failure_threshold=CB_FAILURE_THRESHOLD,
    recovery_timeout=CB_RECOVERY_TIMEOUT,
)

stop_event = threading.Event()

def outbox_publisher_worker():
    """Legge gli eventi non pubblicati da outbox_events e li invia su Kafka."""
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

                        ORDERS_BY_STATUS.labels(status=status).inc()
                        if order.created_at:
                            created = order.created_at
                            if created.tzinfo is None:
                                created = created.replace(tzinfo=timezone.utc)
                            elapsed = (datetime.now(timezone.utc) - created).total_seconds()
                            ORDER_LATENCY_SECONDS.observe(max(0.0, elapsed))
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

def _fetch_price_with_retry(ticker: str):
    last_exc = None
    for attempt in range(2):
        try:
            response = httpx.get(f"{MARKET_DATA_SERVICE_URL}/prices/{ticker}", timeout=5.0)
            if response.status_code == 404:
                return None
            if response.status_code >= 500:
                last_exc = RuntimeError("Errore interno servizio market-data")
            elif response.status_code != 200:
                raise HTTPException(status_code=502, detail="Errore servizio market-data")
            else:
                data = response.json()
                return float(data["last_close"]), str(data["last_date"])
        except httpx.RequestError as exc:
            last_exc = exc

        if attempt == 0:
            time.sleep(0.3)

    raise last_exc

def verify_user_exists(email):
    try:
        response = httpx.get(f"{USERS_SERVICE_URL}/users/{email}", timeout=5.0)
    except httpx.RequestError as exc:
        raise HTTPException(status_code=503, detail=f"Servizio users non raggiungibile: {exc}")
    if response.status_code == 404:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Errore servizio users")

def get_current_price(ticker):
    try:
        result = market_data_cb.call(_fetch_price_with_retry, ticker)
    except CircuitBreakerOpenException:
        raise HTTPException(
            status_code=503,
            detail="Servizio market-data temporaneamente non disponibile (circuit breaker aperto)",
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"market-data non raggiungibile: {exc}")

    if result is None:
        raise HTTPException(status_code=404, detail="Ticker non trovato su market-data")
    return result

@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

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

    ORDERS_BY_STATUS.labels(status="PENDING").inc()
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