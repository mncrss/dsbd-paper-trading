from concurrent import futures
import logging

import grpc
from sqlalchemy import select

from app.config import GRPC_PORT
from app.db import SessionLocal
from app.models import AppliedOrder, Portfolio, Position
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
            already = session.get(AppliedOrder, request.order_id)
            if already is not None:
                pf = session.get(Portfolio, request.user_email)
                current_cash = pf.cash if pf else 0.0
                return portfolio_pb2.OrderResponse(
                    executed=already.executed,
                    reason=already.reason,
                    new_cash=round(current_cash, 4),
                )

            if qty <= 0 or price <= 0 or side not in ("BUY", "SELL"):
                reason = "Parametri ordine non validi"
                session.add(AppliedOrder(order_id=request.order_id, executed=False, reason=reason))
                session.commit()
                return portfolio_pb2.OrderResponse(executed=False, reason=reason, new_cash=0.0)

            portfolio = session.scalar(select(Portfolio).where(Portfolio.user_email == request.user_email).with_for_update())
            if portfolio is None:
                reason = "Portafoglio non trovato"
                session.add(AppliedOrder(order_id=request.order_id, executed=False, reason=reason))
                session.commit()
                return portfolio_pb2.OrderResponse(executed=False, reason=reason, new_cash=0.0)

            position = session.scalar(select(Position).where(Position.user_email == request.user_email, Position.ticker == ticker).with_for_update())
            total_amount = round(qty * price, 4)

            if side == "BUY":
                if portfolio.cash < total_amount:
                    reason = "Cash insufficiente"
                    session.add(AppliedOrder(order_id=request.order_id, executed=False, reason=reason))
                    session.commit()
                    return portfolio_pb2.OrderResponse(executed=False, reason=reason, new_cash=round(portfolio.cash, 4))

                portfolio.cash = round(portfolio.cash - total_amount, 4)
                if position is None:
                    session.add(Position(user_email=request.user_email, ticker=ticker, quantity=qty))
                else:
                    position.quantity += qty

            elif side == "SELL":
                if position is None or position.quantity < qty:
                    reason = "Quantità azioni insufficiente"
                    session.add(AppliedOrder(order_id=request.order_id, executed=False, reason=reason))
                    session.commit()
                    return portfolio_pb2.OrderResponse(executed=False, reason=reason, new_cash=round(portfolio.cash, 4))

                portfolio.cash = round(portfolio.cash + total_amount, 4)
                position.quantity -= qty
                if position.quantity == 0:
                    session.delete(position)

            reason = "Ordine eseguito"
            session.add(AppliedOrder(order_id=request.order_id, executed=True, reason=reason))
            session.commit()
            logger.info("Ordine %s (%s %s x %s) eseguito per %s", request.order_id, side, qty, ticker, request.user_email)

            return portfolio_pb2.OrderResponse(executed=True, reason=reason, new_cash=round(portfolio.cash, 4))

def start_grpc_server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    portfolio_pb2_grpc.add_PortfolioServiceServicer_to_server(PortfolioServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    logger.info("Server gRPC portfolio avviato sulla porta %s", GRPC_PORT)
    return server