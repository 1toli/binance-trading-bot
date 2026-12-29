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



@pytest.mark.asyncio
async def test_orchestrator_installs_protection_after_demo_entry_fill():
    class FilledExecution(FakeExecution):
        async def submit_entry(self, **kwargs):
            self.orders.append(kwargs)
            return {"status": "FILLED", "executedQty": "0.01", "orderId": 9}

    class FakeProtection:
        def __init__(self):
            self.calls = []
        async def protect_position(self, **kwargs):
            self.calls.append(kwargs)
            return {"verified": True}

    execution, protection = FilledExecution(), FakeProtection()
    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=FakeAI(),
        risk_context=FakeContext(),
        risk_gate=RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5"))),
        execution=execution, audit=FakeAudit(), intervals=("5m",),
        protection=protection, stop_loss_pct=Decimal("0.01"),
        take_profit_pct=Decimal("0.02"),
    )
    result = await service.evaluate_and_execute(
        symbol="BTCUSDT", proposed_notional=Decimal("100"),
    )
    assert result["status"] == "submitted"
    assert result["protection"]["verified"] is True
    assert len(protection.calls) == 1
    assert protection.calls[0]["symbol"] == "BTCUSDT"


@pytest.mark.asyncio
async def test_orchestrator_surfaces_protection_failure_after_entry():
    class FilledExecution(FakeExecution):
        async def submit_entry(self, **kwargs):
            return {"status": "FILLED", "executedQty": "0.01", "orderId": 9}

    class BrokenProtection:
        async def protect_position(self, **kwargs):
            raise RuntimeError("protection unavailable")

    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=FakeAI(),
        risk_context=FakeContext(),
        risk_gate=RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5"))),
        execution=FilledExecution(), audit=FakeAudit(), intervals=("5m",),
        protection=BrokenProtection(),
    )
    result = await service.evaluate_and_execute(
        symbol="BTCUSDT", proposed_notional=Decimal("100"),
    )
    assert result["status"] == "protection_failed_manual_intervention"



@pytest.mark.asyncio
async def test_orchestrator_executes_ai_close_from_reconciled_exchange_quantity():
    class CloseAI:
        async def analyze(self, snapshot, evidence):
            return AIDecision(TradeAction.CLOSE, Decimal("0.95"), "exit signal", "fake",
                              input_fingerprint="close-snapshot-1")

    class PositionContext:
        async def build(self, snapshot, proposed_notional):
            return RiskContext(datetime.now(timezone.utc), Decimal("100"),
                               Decimal(proposed_notional), Decimal("0"), Decimal("2"),
                               0, True, True, True, True)

    class PositionExecution(FakeExecution):
        def __init__(self):
            super().__init__()
            self.closed = []
        async def reconcile_account(self):
            return {"reconciled": True, "dualSidePosition": False,
                    "positions": [{"symbol": "BTCUSDT", "positionAmt": "0.015"}]}
        async def close_position(self, **kwargs):
            self.closed.append(kwargs)
            return {"status": "FILLED", "orderId": 10}

    execution = PositionExecution()
    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=CloseAI(),
        risk_context=PositionContext(),
        risk_gate=RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5"))),
        execution=execution, audit=FakeAudit(), intervals=("5m",),
    )
    result = await service.evaluate_and_execute(
        symbol="BTCUSDT", proposed_notional=Decimal("100"),
    )
    assert result["status"] == "closed"
    assert result["action"] == "CLOSE"
    assert execution.closed[0]["quantity"] == "0.015"


@pytest.mark.asyncio
async def test_orchestrator_never_closes_when_user_authorization_is_revoked():
    class CloseAI:
        async def analyze(self, snapshot, evidence):
            return AIDecision(TradeAction.CLOSE, Decimal("0.95"), "exit signal", "fake")

    class UnauthorizedContext:
        async def build(self, snapshot, proposed_notional):
            return RiskContext(datetime.now(timezone.utc), Decimal("100"),
                               Decimal(proposed_notional), Decimal("0"), Decimal("2"),
                               0, True, False, True, True)

    class PositionExecution(FakeExecution):
        async def reconcile_account(self):
            return {"reconciled": True, "dualSidePosition": False,
                    "positions": [{"symbol": "BTCUSDT", "positionAmt": "0.01"}]}
        async def close_position(self, **kwargs):
            raise AssertionError("Close must not be submitted without authorization")

    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=CloseAI(),
        risk_context=UnauthorizedContext(),
        risk_gate=RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5"))),
        execution=PositionExecution(), audit=FakeAudit(), intervals=("5m",),
    )
    result = await service.evaluate_and_execute(
        symbol="BTCUSDT", proposed_notional=Decimal("100"),
    )
    assert result["status"] == "rejected"
    assert result["action"] == "CLOSE"



@pytest.mark.asyncio
async def test_orchestrator_rechecks_authorization_immediately_before_entry():
    class RevokedContext:
        def __init__(self):
            self.calls = 0
        async def build(self, snapshot, proposed_notional):
            self.calls += 1
            return RiskContext(
                datetime.now(timezone.utc), Decimal("0"), Decimal(proposed_notional),
                Decimal("0"), Decimal("2"), 0, True, self.calls == 1, True, True,
            )

    execution, context = FakeExecution(), RevokedContext()
    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=FakeAI(),
        risk_context=context,
        risk_gate=RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5"))),
        execution=execution, audit=FakeAudit(), intervals=("5m",),
    )
    result = await service.evaluate_and_execute(
        symbol="BTCUSDT", proposed_notional=Decimal("100"),
    )
    assert result["status"] == "rejected"
    assert "Final pre-submit check" in result["reason"]
    assert execution.orders == []



@pytest.mark.asyncio
async def test_orchestrator_blocks_symbol_with_persisted_unknown_submission():
    class BlockedAudit(FakeAudit):
        async def is_symbol_blocked(self, symbol):
            return symbol == "BTCUSDT"

    execution = FakeExecution()
    service = TradingOrchestrator(
        market=FakeMarket(), strategy=FakeStrategy(), ai=FakeAI(),
        risk_context=FakeRiskContext(),
        risk_gate=RiskGate(RiskLimits(Decimal("500"), Decimal("50"), Decimal("5"))),
        execution=execution, audit=BlockedAudit(), intervals=("5m",),
    )
    result = await service.evaluate_and_execute(
        symbol="BTCUSDT", proposed_notional=Decimal("100"),
    )
    assert result["status"] == "submission_unknown_reconcile_required"
    assert execution.orders == []
