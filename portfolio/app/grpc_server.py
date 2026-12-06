from concurrent import futures
import logging

import grpc
from sqlalchemy import select

from app.config import GRPC_PORT
from app.db import SessionLocal
from app.models import Portfolio, Position
import portfolio_pb2
import portfolio_pb2_grpc

logger = logging.getLogger("portfolio-grpc")


class PortfolioServicer(portfolio_pb2_grpc.PortfolioServiceServicer):
    def ApplyOrder(self, request, context):
        ticker = request.ticker.upper().strip()
        side = request.side.upper().strip()
        qty = request.quantity
        price = request.price

        with SessionLocal() as session:
            portfolio = session.scalar(select(Portfolio).where(Portfolio.user_email == request.user_email))
            if portfolio is None:
                return portfolio_pb2.OrderResponse(executed=False, reason="Portafoglio non trovato", new_cash=0.0)

            position = session.scalar(select(Position).where(Position.user_email == request.user_email, Position.ticker == ticker))

            if side == "BUY":
                if portfolio.cash < price:
                    return portfolio_pb2.OrderResponse(executed=False, reason="Cash insufficiente", new_cash=portfolio.cash)

                portfolio.cash = portfolio.cash - price
                if position is None:
                    session.add(Position(user_email=request.user_email, ticker=ticker, quantity=qty))
                else:
                    position.quantity += qty

            elif side == "SELL":
                # TODO: implementare vendita azioni
                return portfolio_pb2.OrderResponse(executed=False, reason="Vendita non ancora implementata", new_cash=portfolio.cash)

            session.commit()
            return portfolio_pb2.OrderResponse(executed=True, reason="Ordine eseguito", new_cash=portfolio.cash)


def start_grpc_server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    portfolio_pb2_grpc.add_PortfolioServiceServicer_to_server(PortfolioServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    logger.info("Server gRPC portfolio avviato sulla porta %s", GRPC_PORT)
    return server