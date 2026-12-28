"""Deterministic pre-trade risk gate. No network calls or model discretion."""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from .contracts import AIDecision, MarketSnapshot, RiskLimits, StrategyEvidence, TradeAction
from .decision import require_consensus

@dataclass(frozen=True)
class RiskContext:
    now: datetime
    current_position_notional: Decimal
    proposed_notional: Decimal
    daily_realized_pnl: Decimal
    leverage: Decimal
    open_order_count_last_minute: int
    trading_enabled: bool
    user_authorized: bool
    exchange_connected: bool
    account_reconciled: bool
    available_balance: Decimal | None = None
    protection_verified: bool = True
    pending_orders: bool = False

@dataclass(frozen=True)
class RiskResult:
    approved: bool
    action: TradeAction
    reason: str
    allowed_notional: Decimal = Decimal("0")

class RiskGate:
    def __init__(self, limits: RiskLimits):
        limits.validate()
        self.limits = limits

    def evaluate(self, snapshot: MarketSnapshot, strategy: StrategyEvidence,
                 ai: AIDecision, context: RiskContext) -> RiskResult:
        def reject(reason: str) -> RiskResult:
            return RiskResult(False, TradeAction.HOLD, reason)
        try:
            snapshot.validate()
            strategy.validate()
            ai.validate()
        except (ValueError, TypeError, ArithmeticError) as exc:
            return reject(f"Input validation failed: {exc}")
        if ai.action == TradeAction.CLOSE:
            return reject("CLOSE is an exit workflow, never a new-entry approval")
        if context.now.tzinfo is None:
            return reject("Risk clock must be timezone-aware")
        numeric = {
            "current_position_notional": context.current_position_notional,
            "proposed_notional": context.proposed_notional,
            "daily_realized_pnl": context.daily_realized_pnl,
            "leverage": context.leverage,
        }
        if context.available_balance is not None:
            numeric["available_balance"] = context.available_balance
        if any(not isinstance(v, Decimal) or not v.is_finite() for v in numeric.values()):
            return reject("Risk context contains a non-finite or invalid decimal")
        if context.open_order_count_last_minute < 0:
            return reject("Open order count cannot be negative")
        if context.pending_orders:
            return reject("An exchange order is still pending; reconcile before another entry")
        age = (context.now - snapshot.observed_at).total_seconds()
        if age < -2 or age > self.limits.max_snapshot_age_seconds:
            return reject("Market snapshot is stale or from the future")
        if not context.exchange_connected:
            return reject("Exchange connection unavailable")
        if not context.account_reconciled:
            return reject("Account and positions are not reconciled")
        if not context.trading_enabled:
            return reject("Trading switch is disabled")
        if not context.user_authorized:
            return reject("User authorization is missing")
        if context.daily_realized_pnl <= -self.limits.max_daily_loss:
            return reject("Daily loss limit reached")
        if context.leverage < 1 or context.leverage > self.limits.max_leverage:
            return reject("Leverage outside configured limit")
        if context.open_order_count_last_minute >= self.limits.max_orders_per_minute:
            return reject("Order rate limit reached")
        try:
            action = require_consensus(strategy, ai,
                min_ai_confidence=self.limits.min_ai_confidence,
                min_strategy_confidence=self.limits.min_strategy_confidence)
        except (ValueError, TypeError, ArithmeticError) as exc:
            return reject(f"Decision validation failed: {exc}")
        if action not in {TradeAction.LONG, TradeAction.SHORT}:
            return reject("No valid entry consensus")
        if context.current_position_notional > 0 and not context.protection_verified:
            return reject("Existing position lacks verified stop-loss/take-profit protection")
        if context.current_position_notional > 0:
            return reject("Scale-in is disabled while a position is open; wait for an AI CLOSE decision")
        if context.proposed_notional <= 0 or context.current_position_notional < 0:
            return reject("Position notionals are invalid")
        remaining = self.limits.max_position_notional
        allowed = min(context.proposed_notional, remaining)
        if allowed <= 0:
            return reject("Maximum position notional reached")
        if context.available_balance is not None and allowed / context.leverage > context.available_balance:
            return reject("Insufficient available balance for required margin")
        return RiskResult(True, action, "Risk checks passed", allowed)
