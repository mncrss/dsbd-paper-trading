import logging
from pathlib import Path
import sys
import time

sys.path.append(str(Path(__file__).resolve().parent))

from fastapi import Depends, FastAPI, HTTPException
import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import (
    INITIAL_CASH,
    PAUSE,
    USERS_ATTEMPTS,
    USERS_SERVICE_URL,
    USERS_TIMEOUT,
)
from app.db import Base, engine, get_session
from app.grpc_server import start_grpc_server
from app.models import Portfolio, Position
from app.schemas import PortfolioCreate, PortfolioOut, PositionOut

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("portfolio")

Base.metadata.create_all(engine)

grpc_server = start_grpc_server()

app = FastAPI(title="portfolio")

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
            logger.warning("Tentativo %s/%s fallito verso users: %s", attempt + 1, USERS_ATTEMPTS, exc)
            if attempt < USERS_ATTEMPTS - 1:
                time.sleep(PAUSE)

    raise HTTPException(status_code=503, detail="Servizio users non raggiungibile")


@app.post("/portfolios", response_model=PortfolioOut, status_code=201)
def create_portfolio(data: PortfolioCreate, session: Session = Depends(get_session)):
    verify_user_exists(data.user_email)

    existing = session.get(Portfolio, data.user_email)
    if existing is not None:
        raise HTTPException(status_code=400, detail="Portafoglio già esistente per questo utente")

    portfolio = Portfolio(user_email=data.user_email, cash=INITIAL_CASH)
    session.add(portfolio)
    session.commit()
    return PortfolioOut(user_email=portfolio.user_email, cash=portfolio.cash, positions=[])

@app.get("/portfolios/{email}", response_model=PortfolioOut)
def get_portfolio(email: str, session: Session = Depends(get_session)):
    portfolio = session.get(Portfolio, email)
    if portfolio is None:
        raise HTTPException(status_code=404, detail="Portafoglio non trovato")

    positions = session.scalars(select(Position).where(Position.user_email == email)).all()

    return PortfolioOut(
        user_email=portfolio.user_email,
        cash=portfolio.cash,
        positions=[PositionOut(ticker=p.ticker, quantity=p.quantity) for p in positions],
    )

@app.delete("/portfolios/{email}", status_code=204)
def delete_portfolio(email: str, session: Session = Depends(get_session)):
    portfolio = session.get(Portfolio, email)
    if portfolio is None:
        raise HTTPException(status_code=404, detail="Portafoglio non trovato")

    positions = session.scalars(select(Position).where(Position.user_email == email)).all()
    for pos in positions:
        session.delete(pos)

    session.delete(portfolio)
    session.commit()
    return None