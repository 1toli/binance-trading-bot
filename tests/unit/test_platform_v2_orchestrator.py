from datetime import datetime, timezone
from decimal import Decimal
import pytest

from src.platform_v2.contracts import (
    AIDecision, Candle, MarketSnapshot, StrategyEvidence, TradeAction,
)
from src.platform_v2.orchestrator import TradingOrchestrator
from src.platform_v2.risk import RiskContext, RiskGate
from src.platform_v2.contracts import RiskLimits

class FakeMarket:
    async def snapshot(self, symbol, intervals):
        now = datetime.now(timezone.utc)
        candle = Candle(symbol, "5m", now, now, Decimal("100"), Decimal("101"),
                        Decimal("99"), Decimal("100"), Decimal("1"), True)
        return MarketSnapshot(symbol, now, {"5m": (candle,)}, Decimal("100"), "test")

class FakeStrategy:
    async def evaluate(self, snapshot):
        return StrategyEvidence(TradeAction.LONG, Decimal("0.9"), ("test",), "uptrend")

class FakeAI:
    async def analyze(self, snapshot, evidence):
        return AIDecision(TradeAction.LONG, Decimal("0.95"), "confirmed", "fake",
                          input_fingerprint="snapshot-1")

class FakeContext:
    async def build(self, snapshot, proposed_notional):
        return RiskContext(datetime.now(timezone.utc), Decimal("0"), Decimal(proposed_notional),
                           Decimal("0"), Decimal("2"), 0, True, True, True, True)

class FakeAudit:
    def __init__(self): self.events = []
    async def record(self, event_type, payload): self.events.append((event_type, payload))

class FakeExecution:
    def __init__(self): self.orders = []
    async def submit_entry(self, **kwargs):
        self.orders.append(kwargs)
        return {"status": "accepted", "orderId": "paper-1"}
    async def close_position(self, **kwargs): return {}
    async def reconcile_account(self): return {"ok": True}

@pytest.mark.asyncio
async def test_orchestrator_runs_risk_gate_before_entry():
    audit, execution = FakeAudit(), FakeExecution()
    gate = RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5")))
    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=FakeAI(),
        risk_context=FakeContext(), risk_gate=gate, execution=execution,
        audit=audit, intervals=("5m",),
    )
    result = await service.evaluate_and_execute(symbol="BTCUSDT", proposed_notional=Decimal("100"))
    assert result["status"] == "submitted"
    assert len(execution.orders) == 1
    assert execution.orders[0]["side"] == "BUY"
    assert execution.orders[0]["reference_price"] == "100"
    assert audit.events[0][0] == "risk_evaluated"

@pytest.mark.asyncio
async def test_orchestrator_does_not_retry_uncertain_submission():
    class UncertainExecution(FakeExecution):
        async def submit_entry(self, **kwargs):
            raise TimeoutError("private response lost")
    audit, execution = FakeAudit(), UncertainExecution()
    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=FakeAI(),
        risk_context=FakeContext(),
        risk_gate=RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5"))),
        execution=execution, audit=audit, intervals=("5m",),
    )
    result = await service.evaluate_and_execute(symbol="BTCUSDT", proposed_notional=Decimal("100"))
    assert result["status"] == "submission_unknown_reconcile_required"
    assert result["client_order_id"].startswith("v2_")
