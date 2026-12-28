"""Typed contracts shared by the v2 trading pipeline."""
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Mapping, Optional

class TradeAction(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"
    HOLD = "HOLD"
    CLOSE = "CLOSE"

@dataclass(frozen=True)
class Candle:
    symbol: str
    interval: str
    open_time: datetime
    close_time: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    closed: bool

    def validate(self) -> None:
        if not self.symbol or not self.interval:
            raise ValueError("Candle symbol and interval are required")
        if self.open_time.tzinfo is None or self.close_time.tzinfo is None:
            raise ValueError("Candle timestamps must be timezone-aware")
        if self.close_time < self.open_time:
            raise ValueError("Candle close_time precedes open_time")
        values = (self.open, self.high, self.low, self.close, self.volume)
        if any(not isinstance(v, Decimal) or not v.is_finite() for v in values):
            raise ValueError("Candle values must be finite decimals")
        if min(self.open, self.high, self.low, self.close) <= 0 or self.volume < 0:
            raise ValueError("Candle prices must be positive and volume non-negative")
        if self.high < max(self.open, self.close, self.low):
            raise ValueError("Candle high is inconsistent")
        if self.low > min(self.open, self.close, self.high):
            raise ValueError("Candle low is inconsistent")

@dataclass(frozen=True)
class MarketSnapshot:
    symbol: str
    observed_at: datetime
    candles: Mapping[str, tuple[Candle, ...]]
    mark_price: Decimal
    source: str
    sequence: Optional[int] = None

    def validate(self) -> None:
        if not self.symbol or not self.source or self.observed_at.tzinfo is None:
            raise ValueError("Snapshot identity and timezone-aware timestamp required")
        if not isinstance(self.mark_price, Decimal) or not self.mark_price.is_finite() or self.mark_price <= 0 or not self.candles:
            raise ValueError("Snapshot requires finite positive mark price and candles")
        for interval, rows in self.candles.items():
            if not rows:
                raise ValueError(f"No candles supplied for {interval}")
            for candle in rows:
                candle.validate()
                if candle.symbol != self.symbol or candle.interval != interval:
                    raise ValueError("Candle does not match snapshot key")

@dataclass(frozen=True)
class StrategyEvidence:
    action: TradeAction
    confidence: Decimal
    strategy_names: tuple[str, ...] = ()
    rationale: str = ""

    def validate(self) -> None:
        if not isinstance(self.confidence, Decimal) or not self.confidence.is_finite() or not Decimal("0") <= self.confidence <= Decimal("1"):
            raise ValueError("Strategy confidence must be a finite value between 0 and 1")
        if self.action in {TradeAction.CLOSE}:
            raise ValueError("Strategy evidence cannot issue a close command")

@dataclass(frozen=True)
class AIDecision:
    action: TradeAction
    confidence: Decimal
    rationale: str
    model: str
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    input_fingerprint: str = ""

    def validate(self) -> None:
        if not self.confidence.is_finite() or not Decimal("0") <= self.confidence <= Decimal("1"):
            raise ValueError("AI confidence must be a finite value between 0 and 1")
        if not self.rationale.strip() or not self.model.strip():
            raise ValueError("AI rationale and model are required")
        if self.created_at.tzinfo is None:
            raise ValueError("AI decision timestamp must be timezone-aware")

@dataclass(frozen=True)
class RiskLimits:
    max_position_notional: Decimal
    max_daily_loss: Decimal
    max_leverage: Decimal
    max_orders_per_minute: int = 5
    max_snapshot_age_seconds: int = 15
    min_ai_confidence: Decimal = Decimal("0.75")
    min_strategy_confidence: Decimal = Decimal("0.60")

    def validate(self) -> None:
        numeric_limits = (self.max_position_notional, self.max_daily_loss, self.max_leverage)
        if any(not isinstance(v, Decimal) or not v.is_finite() for v in numeric_limits):
            raise ValueError("Risk limits must be finite decimals")
        if self.max_position_notional <= 0 or self.max_daily_loss <= 0 or self.max_leverage < 1:
            raise ValueError("Risk limits must be positive and leverage at least one")
        if self.max_orders_per_minute < 1 or self.max_snapshot_age_seconds < 1:
            raise ValueError("Rate and freshness limits must be positive")
        if not isinstance(self.min_ai_confidence, Decimal) or not self.min_ai_confidence.is_finite() or not Decimal("0") <= self.min_ai_confidence <= Decimal("1"):
            raise ValueError("Invalid AI confidence threshold")
        if not isinstance(self.min_strategy_confidence, Decimal) or not self.min_strategy_confidence.is_finite() or not Decimal("0") <= self.min_strategy_confidence <= Decimal("1"):
            raise ValueError("Invalid strategy confidence threshold")
