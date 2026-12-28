"""Deterministic in-memory USD-M style paper execution adapter."""
from __future__ import annotations
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from typing import Any

class PaperExecutionAdapter:
    """Simulates one-way positions; no exchange connectivity or real funds."""
    def __init__(self, *, starting_balance: Decimal = Decimal("10000"),
                 leverage: Decimal = Decimal("1")):
        if not starting_balance.is_finite() or starting_balance <= 0:
            raise ValueError("Starting balance must be finite and positive")
        if not leverage.is_finite() or leverage < 1:
            raise ValueError("Paper leverage must be finite and at least one")
        self.balance = starting_balance
        self.leverage = leverage
        self.positions: dict[str, dict[str, Decimal | str]] = {}
        self.orders: dict[str, dict[str, Any]] = {}
        self.realized_pnl = Decimal("0")
        self.realized_pnl_by_day: dict[str, Decimal] = {}
        self.order_times: list[datetime] = []

    async def submit_entry(self, *, symbol: str, side: str, notional: str,
                           reference_price: str, client_order_id: str) -> dict[str, Any]:
        if client_order_id in self.orders:
            return self.orders[client_order_id]
        amount, price = Decimal(notional), Decimal(reference_price)
        if not amount.is_finite() or amount <= 0 or not price.is_finite() or price <= 0:
            raise ValueError("Paper order notional or price is invalid")
        if side not in {"BUY", "SELL"} or not symbol:
            raise ValueError("Paper order side or symbol is invalid")
        margin = amount / self.leverage
        if margin > self.balance:
            raise ValueError("Insufficient paper margin")
        signed_qty = amount / price * (Decimal("1") if side == "BUY" else Decimal("-1"))
        existing = self.positions.get(symbol)
        if existing and Decimal(existing["quantity"]) * signed_qty < 0:
            raise ValueError("Opposite-side entry blocked; close the existing position first")
        if existing:
            old_qty = Decimal(existing["quantity"])
            old_price = Decimal(existing["entry_price"])
            new_qty = old_qty + signed_qty
            avg_price = (abs(old_qty) * old_price + abs(signed_qty) * price) / abs(new_qty)
            existing["quantity"], existing["entry_price"] = new_qty, avg_price
            existing["margin"] = Decimal(existing["margin"]) + margin
        else:
            self.positions[symbol] = {"quantity": signed_qty, "entry_price": price,
                                      "margin": margin}
        self.balance -= margin
        self.order_times.append(datetime.now(timezone.utc))
        result = {"status": "FILLED", "mode": "PAPER", "symbol": symbol,
                  "side": side, "quantity": str(abs(signed_qty)),
                  "reference_price": str(price), "notional": str(amount),
                  "margin": str(margin), "client_order_id": client_order_id}
        self.orders[client_order_id] = result
        return result

    async def close_position(self, *, symbol: str, quantity: str,
                             reference_price: str, client_order_id: str) -> dict[str, Any]:
        if client_order_id in self.orders:
            return self.orders[client_order_id]
        position = self.positions.get(symbol)
        qty, price = Decimal(quantity), Decimal(reference_price)
        if not position or not qty.is_finite() or qty <= 0 or not price.is_finite() or price <= 0:
            raise ValueError("Paper close quantity, price, or position is invalid")
        signed = Decimal(position["quantity"])
        if qty > abs(signed):
            raise ValueError("Reduce-only paper close exceeds position size")
        direction = Decimal("1") if signed > 0 else Decimal("-1")
        pnl = (price - Decimal(position["entry_price"])) * qty * direction
        margin_release = Decimal(position["margin"]) * qty / abs(signed)
        remaining = signed - direction * qty
        self.balance += margin_release + pnl
        self.realized_pnl += pnl
        day = datetime.now(timezone.utc).date().isoformat()
        self.realized_pnl_by_day[day] = self.realized_pnl_by_day.get(day, Decimal("0")) + pnl
        self.order_times.append(datetime.now(timezone.utc))
        if remaining == 0:
            del self.positions[symbol]
        else:
            position["quantity"] = remaining
            position["margin"] = Decimal(position["margin"]) - margin_release
        result = {"status": "FILLED", "mode": "PAPER", "symbol": symbol,
                  "side": "SELL" if direction > 0 else "BUY",
                  "closed_quantity": str(qty), "fill_price": str(price),
                  "realized_pnl": str(pnl), "client_order_id": client_order_id}
        self.orders[client_order_id] = result
        return result

    def count_orders_last_minute(self, now: datetime | None = None) -> int:
        current = now or datetime.now(timezone.utc)
        cutoff = current - timedelta(minutes=1)
        self.order_times = [stamp for stamp in self.order_times if stamp >= cutoff]
        return len(self.order_times)

    async def reconcile_account(self) -> dict[str, Any]:
        return {"mode": "PAPER", "available_balance": str(self.balance),
                "realized_pnl": str(self.realized_pnl),
                "realized_pnl_by_day": {k: str(v) for k, v in self.realized_pnl_by_day.items()},
                "open_positions": {k: {n: str(v) for n, v in p.items()}
                                   for k, p in self.positions.items()},
                "orders": len(self.orders)}
