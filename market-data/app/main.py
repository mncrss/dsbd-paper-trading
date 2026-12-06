import logging
import threading
import time

from fastapi import Depends, FastAPI, HTTPException, Query
import httpx
from sqlalchemy import desc, select
from sqlalchemy.orm import Session
import yfinance as yf

from app.config import (
    PAUSE,
    UPDATE_INTERVAL_MINUTES,
    USERS_ATTEMPTS,
    USERS_SERVICE_URL,
    USERS_TIMEOUT,
)
from app.db import Base, engine, get_session, SessionLocal
from app.models import DailyPrice, WatchlistItem
from app.schemas import PriceOut, WatchlistIn, WatchlistOut

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("market-data")

Base.metadata.create_all(engine)

def fetch_and_save_prices(ticker: str, session: Session):
    ticker = ticker.upper().strip()
    df = yf.Ticker(ticker).history(period="1mo")

    if df.empty:
        return 0

    saved_count = 0
    for idx, row in df.iterrows():
        date_str = idx.strftime("%Y-%m-%d")
        existing = session.scalar(
            select(DailyPrice).where(
                DailyPrice.ticker == ticker,
                DailyPrice.date == date_str,
            )
        )
        if existing:
            existing.open = float(row["Open"])
            existing.high = float(row["High"])
            existing.low = float(row["Low"])
            existing.close = float(row["Close"])
            existing.volume = int(row["Volume"])
        else:
            price = DailyPrice(
                ticker=ticker,
                date=date_str,
                open=float(row["Open"]),
                high=float(row["High"]),
                low=float(row["Low"]),
                close=float(row["Close"]),
                volume=int(row["Volume"]),
            )
            session.add(price)
        saved_count += 1

    session.commit()
    return saved_count

def periodic_price_updater():
    while True:
        time.sleep(UPDATE_INTERVAL_MINUTES * 60)
        logger.info("Avvio aggiornamento periodico dei prezzi delle watchlist...")
        with SessionLocal() as session:
            tickers = session.scalars(select(WatchlistItem.ticker).distinct()).all()
            for ticker in tickers:
                try:
                    fetch_and_save_prices(ticker, session)
                except Exception as exc:
                    logger.error("Errore aggiornamento automatico per %s: %s", ticker, exc)


threading.Thread(target=periodic_price_updater, daemon=True).start()

app = FastAPI(title="market-data")

def verify_user_exists(email: str):
    for attempt in range(USERS_ATTEMPTS):
        try:
            response = httpx.get(f"{USERS_SERVICE_URL}/users/{email}", timeout=USERS_TIMEOUT)
            if response.status_code == 404:
                raise HTTPException(status_code=404, detail="Utente non trovato")
            if response.status_code == 200:
                return
            raise HTTPException(status_code=502, detail="Errore dal servizio users")
        except httpx.RequestError as exc:
            logger.warning("Tentativo %s/%s fallito verso users: %s",
                    attempt + 1,
                    USERS_ATTEMPTS,
                    exc,
            )
            if attempt < USERS_ATTEMPTS - 1:
                time.sleep(PAUSE)

    raise HTTPException(status_code=503, detail="Servizio users non raggiungibile")

@app.post("/watchlist", response_model=WatchlistOut, status_code=201)
def add_to_watchlist(data: WatchlistIn, session: Session = Depends(get_session)):
    ticker = data.ticker.upper().strip()
    verify_user_exists(data.user_email)

    existing = session.scalar(
        select(WatchlistItem).where(
            WatchlistItem.user_email == data.user_email,
            WatchlistItem.ticker == ticker,
        )
    )
    if existing:
        raise HTTPException(status_code=400, detail="Titolo già presente nella watchlist")

    saved = fetch_and_save_prices(ticker, session)
    if saved == 0:
        raise HTTPException(status_code=404, detail="Ticker non valido o nessun dato disponibile")

    item = WatchlistItem(user_email=data.user_email, ticker=ticker)
    session.add(item)
    session.commit()
    logger.info("Aggiunto %s alla watchlist di %s", ticker, data.user_email)
    return item


@app.get("/watchlist/{email}", response_model=list[WatchlistOut])
def get_watchlist(email: str, session: Session = Depends(get_session)):
    verify_user_exists(email)
    items = session.scalars(
        select(WatchlistItem).where(WatchlistItem.user_email == email)
    ).all()
    return items


@app.delete("/watchlist/{email}/{ticker}", status_code=204)
def remove_from_watchlist(email: str, ticker: str, session: Session = Depends(get_session)):
    ticker = ticker.upper().strip()
    item = session.scalar(
        select(WatchlistItem).where(
            WatchlistItem.user_email == email,
            WatchlistItem.ticker == ticker,
        )
    )
    if not item:
        raise HTTPException(status_code=404, detail="Elemento non trovato nella watchlist")

    session.delete(item)
    session.commit()
    logger.info("Rimosso %s dalla watchlist di %s", ticker, email)
    return None


@app.post("/prices/{ticker}/refresh")
def refresh_prices(ticker: str, session: Session = Depends(get_session)):
    ticker = ticker.upper().strip()
    saved = fetch_and_save_prices(ticker, session)
    if saved == 0:
        raise HTTPException(status_code=404, detail="Ticker non trovato su Yahoo Finance")
    return {"ticker": ticker, "records_saved": saved}


@app.get("/prices/{ticker}", response_model=PriceOut)
def get_price_stats(
    ticker: str,
    days: int = Query(default=5, ge=1, le=30),
    session: Session = Depends(get_session),
):
    ticker = ticker.upper().strip()
    prices = session.scalars(
        select(DailyPrice)
        .where(DailyPrice.ticker == ticker)
        .order_by(desc(DailyPrice.date))
        .limit(days)
    ).all()

    if not prices:
        fetch_and_save_prices(ticker, session)
        prices = session.scalars(
            select(DailyPrice)
            .where(DailyPrice.ticker == ticker)
            .order_by(desc(DailyPrice.date))
            .limit(days)
        ).all()

    if not prices:
        raise HTTPException(status_code=404, detail="Nessun dato disponibile per questo ticker")

    last_record = prices[0]
    avg_close = sum(p.close for p in prices) / len(prices)

    return PriceOut(
        ticker=ticker,
        last_date=last_record.date,
        last_close=round(last_record.close, 4),
        avg_close=round(avg_close, 4),
        days_used=len(prices),
    )