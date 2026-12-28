import asyncio
from decimal import Decimal

import pytest

from src.platform_v2.autonomous import AutonomousTradingLoop


class FakeAudit:
    def __init__(self):
        self.events = []

    async def record(self, event_type, payload):
        self.events.append((event_type, payload))


class FakeOrchestrator:
    def __init__(self):
        self.calls = []
        self.called = asyncio.Event()

    async def evaluate_and_execute(self, *, symbol, proposed_notional):
        self.calls.append((symbol, proposed_notional))
        self.called.set()
        return {"status": "rejected", "action": "HOLD"}


@pytest.mark.asyncio
async def test_autonomous_loop_runs_sequentially_and_stops_cleanly():
    orchestrator, audit = FakeOrchestrator(), FakeAudit()
    loop = AutonomousTradingLoop(
        orchestrator=orchestrator, audit=audit,
        symbols=("BTCUSDT", "ETHUSDT"),
        proposed_notional=Decimal("25"), interval_seconds=10,
    )
    await loop.start()
    await asyncio.wait_for(orchestrator.called.wait(), timeout=1)
    await loop.stop()
    assert loop.running is False
    assert orchestrator.calls[0][0] == "BTCUSDT"
    assert loop.status()["symbols"] == ["BTCUSDT", "ETHUSDT"]
    assert audit.events[0][0] == "autonomous_cycle_result"


def test_autonomous_loop_rejects_invalid_symbols_and_fast_intervals():
    audit, orchestrator = FakeAudit(), FakeOrchestrator()
    with pytest.raises(ValueError):
        AutonomousTradingLoop(
            orchestrator=orchestrator, audit=audit, symbols=("BTCUSD",),
            proposed_notional=Decimal("25"), interval_seconds=10,
        )
    with pytest.raises(ValueError):
        AutonomousTradingLoop(
            orchestrator=orchestrator, audit=audit, symbols=("BTCUSDT",),
            proposed_notional=Decimal("25"), interval_seconds=1,
        )
