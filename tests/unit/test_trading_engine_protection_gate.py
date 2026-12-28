"""Trading engine must fail closed when an existing live position lacks protection."""

from datetime import datetime
from decimal import Decimal

import pytest

from src.engines.trading_engine import Position, TradingEngine, TradingState
from src.services import runtime_settings as runtime_settings_module


@pytest.mark.asyncio
async def test_unprotected_existing_position_blocks_new_entry(monkeypatch):
    engine = TradingEngine()
    monkeypatch.setattr(runtime_settings_module.runtime_settings, "_dry_run", False)
    engine.state = TradingState.RUNNING
    engine._positions["BTCUSDT"] = Position(
        symbol="BTCUSDT",
        side="LONG",
        quantity=Decimal("0.01"),
        entry_price=Decimal("50000"),
        current_price=Decimal("50000"),
        unrealized_pnl=Decimal("0"),
        entry_time=datetime.utcnow(),
        protective_orders_ready=False,
    )

    await engine._open_position("ETHUSDT", "LONG", 0.9, {})

    assert "ETHUSDT" not in engine._positions
    assert "ETHUSDT" not in engine._recent_orders
