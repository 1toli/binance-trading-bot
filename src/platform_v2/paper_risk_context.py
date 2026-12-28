"""Paper-mode risk context provider; never authorizes live exchange execution."""
from __future__ import annotations
from datetime import datetime, timezone
from decimal import Decimal
from .contracts import MarketSnapshot
from .paper_execution import PaperExecutionAdapter
from .risk import RiskContext

class PaperRiskContextProvider:
    def __init__(self, *, execution: PaperExecutionAdapter,
                 leverage: Decimal = Decimal("1"), trading_enabled: bool = True):
        if not leverage.is_finite() or leverage < 1:
            raise ValueError("Paper leverage must be finite and at least one")
        self.execution = execution
        self.leverage = leverage
        self.trading_enabled = trading_enabled

    async def build(self, snapshot: MarketSnapshot, proposed_notional: str) -> RiskContext:
        snapshot.validate()
        position = self.execution.positions.get(snapshot.symbol)
        current_notional = (abs(Decimal(position["quantity"])) * snapshot.mark_price
                            if position else Decimal("0"))
        now = datetime.now(timezone.utc)
        return RiskContext(
            now=now,
            current_position_notional=current_notional,
            proposed_notional=Decimal(proposed_notional),
            daily_realized_pnl=self.execution.realized_pnl_by_day.get(now.date().isoformat(), Decimal("0")),
            leverage=self.leverage,
            open_order_count_last_minute=self.execution.count_orders_last_minute(now),
            trading_enabled=self.trading_enabled,
            user_authorized=True,  # paper mode is isolated from live credentials
            exchange_connected=True,
            account_reconciled=True,
            available_balance=self.execution.balance,
        )
