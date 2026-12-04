import logging
import time

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import REPLY_DELAY
from app.db import Base, engine, get_session
from app.models import User
from app.schemas import UserIn, UserOut

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("users")

Base.metadata.create_all(engine)

app = FastAPI(title="users")

@app.post("/users", response_model=UserOut, status_code=201)
def create_user(data: UserIn, session: Session = Depends(get_session)):
    existing = session.scalar(select(User).where(User.email == data.email))
    if existing:
        raise HTTPException(status_code=400, detail="Email già registrata")

    user = User(email=data.email)
    session.add(user)
    session.commit()
    logger.info("Creato utente %s (id=%s)", user.email, user.id)
    time.sleep(REPLY_DELAY)
    return user


@app.get("/users/{email}", response_model=UserOut)
def get_user(email: str, session: Session = Depends(get_session)):
    user = session.scalar(select(User).where(User.email == email))
    if not user:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    return user


@app.delete("/users/{email}", status_code=204)
def delete_user(email: str, session: Session = Depends(get_session)):
    user = session.scalar(select(User).where(User.email == email))
    if not user:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    session.delete(user)
    session.commit()
    logger.info("Eliminato utente %s", email)
    return None