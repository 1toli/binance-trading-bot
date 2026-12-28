"""Deterministic in-memory paper execution adapter for integration testing."""
from __future__ import annotations
from decimal import Decimal
from typing import Any

class PaperExecutionAdapter:
    def __init__(self, *, starting_balance: Decimal = Decimal("10000")):
        if not starting_balance.is_finite() or starting_balance <= 0:
            raise ValueError("Starting balance must be finite and positive")
        self.balance = starting_balance
        self.positions: dict[str, dict[str, Decimal | str]] = {}
        self.orders: dict[str, dict[str, Any]] = {}

    async def submit_entry(self, *, symbol: str, side: str, notional: str,
                           client_order_id: str) -> dict[str, Any]:
        if client_order_id in self.orders:
            return self.orders[client_order_id]
        amount = Decimal(notional)
        if not amount.is_finite() or amount <= 0 or amount > self.balance:
            raise ValueError("Paper order notional is invalid or exceeds available balance")
        if side not in {"BUY", "SELL"} or not symbol:
            raise ValueError("Paper order side or symbol is invalid")
        # Paper adapter records notional only; a live market price/quantity fill model
        # is deliberately kept out of this adapter until market data is injected.
        self.balance -= amount
        result = {"status": "FILLED", "mode": "PAPER", "symbol": symbol,
                  "side": side, "notional": str(amount), "client_order_id": client_order_id}
        self.orders[client_order_id] = result
        return result

    async def close_position(self, *, symbol: str, quantity: str,
                             client_order_id: str) -> dict[str, Any]:
        raise NotImplementedError("Paper position close requires quantity/mark-price ledger integration")

    async def reconcile_account(self) -> dict[str, Any]:
        return {"mode": "PAPER", "balance": str(self.balance),
                "open_positions": len(self.positions), "orders": len(self.orders)}
