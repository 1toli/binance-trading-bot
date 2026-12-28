"""Small deterministic multi-timeframe trend strategy using closed candles only."""
from __future__ import annotations
from decimal import Decimal
from .contracts import MarketSnapshot, StrategyEvidence, TradeAction

def _ema(values: tuple[Decimal, ...], period: int) -> Decimal:
    if len(values) < period:
        raise ValueError(f"At least {period} closes are required")
    alpha = Decimal("2") / Decimal(period + 1)
    value = sum(values[:period], Decimal("0")) / Decimal(period)
    for price in values[period:]:
        value = (price - value) * alpha + value
    return value

class MultiTimeframeTrendStrategy:
    """Conservative EMA alignment; returns HOLD when timeframes disagree."""
    def __init__(self, *, fast_period: int = 5, slow_period: int = 12,
                 required_intervals: tuple[str, ...] = ("5m", "15m", "1h")):
        if fast_period < 2 or slow_period <= fast_period:
            raise ValueError("EMA periods must satisfy 2 <= fast < slow")
        self.fast_period = fast_period
        self.slow_period = slow_period
        self.required_intervals = required_intervals

    async def evaluate(self, snapshot: MarketSnapshot) -> StrategyEvidence:
        snapshot.validate()
        directions = []
        strengths = []
        for interval in self.required_intervals:
            rows = snapshot.candles.get(interval, ())
            closed = tuple(c for c in rows if c.closed)
            if len(closed) < self.slow_period:
                return StrategyEvidence(TradeAction.HOLD, Decimal("0"), ("multi_timeframe_ema",),
                                        f"Insufficient closed candles for {interval}")
            closes = tuple(c.close for c in closed)
            fast = _ema(closes, self.fast_period)
            slow = _ema(closes, self.slow_period)
            if fast == slow:
                return StrategyEvidence(TradeAction.HOLD, Decimal("0"), ("multi_timeframe_ema",),
                                        f"Neutral EMA alignment on {interval}")
            directions.append(TradeAction.LONG if fast > slow else TradeAction.SHORT)
            gap = abs(fast - slow) / slow
            strengths.append(min(Decimal("1"), gap * Decimal("100")))
        if not directions or any(d != directions[0] for d in directions):
            return StrategyEvidence(TradeAction.HOLD, Decimal("0"), ("multi_timeframe_ema",),
                                    "Timeframe trends are not aligned")
        confidence = min(strengths)
        return StrategyEvidence(directions[0], confidence, ("multi_timeframe_ema",),
                                "Closed-candle EMA trend aligned across " + ", ".join(self.required_intervals))
