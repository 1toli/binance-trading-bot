"""Tests that AI confirmation is required before strategy signals are approved."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from importlib import import_module

from src.config import settings

engine_module = import_module('src.engines.trading_engine')


@pytest.mark.asyncio
async def test_ai_confirmation_approves_only_matching_high_confidence_direction(monkeypatch):
    engine = engine_module.TradingEngine.__new__(engine_module.TradingEngine)
    engine._ai_decision_cache = {}
    engine._ai_decision_interval_seconds = 300
    engine._positions = {}

    ai = SimpleNamespace(
        _enabled=True,
        _client=object(),
        generate_trade_decision=AsyncMock(return_value={
            "action": "LONG", "confidence": 0.85, "reason": "Trend confirmed"
        }),
    )
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    monkeypatch.setattr(engine_module, "_active_futures_client", lambda: engine_module.binance_futures_client)
    monkeypatch.setattr(engine_module, "ai_service", ai)
    candles = [[0, "100", "101", "99", "100", "10"] for _ in range(80)]
    monkeypatch.setattr(
        engine_module.binance_futures_client,
        "get_klines",
        AsyncMock(return_value=candles),
    )

    approved, decision = await engine._ai_confirm_signal(
        "BTCUSDT", 1, 0.8, {"interval": "15m", "confidence": 0.8}
    )

    assert approved is True
    assert decision["action"] == "LONG"
    ai.generate_trade_decision.assert_awaited_once()


@pytest.mark.asyncio
async def test_ai_confirmation_rejects_opposite_direction_and_low_confidence(monkeypatch):
    engine = engine_module.TradingEngine.__new__(engine_module.TradingEngine)
    engine._ai_decision_cache = {}
    engine._ai_decision_interval_seconds = 300
    engine._positions = {}

    ai = SimpleNamespace(
        _enabled=True,
        _client=object(),
        generate_trade_decision=AsyncMock(return_value={
            "action": "SHORT", "confidence": 0.99, "reason": "Opposite"
        }),
    )
    monkeypatch.setattr(engine_module, "ai_service", ai)
    candles = [[0, "100", "101", "99", "100", "10"] for _ in range(80)]
    monkeypatch.setattr(
        engine_module.binance_futures_client,
        "get_klines",
        AsyncMock(return_value=candles),
    )

    approved, decision = await engine._ai_confirm_signal(
        "BTCUSDT", 1, 0.8, {"interval": "15m", "confidence": 0.8}
    )

    assert approved is False
    assert decision["action"] == "SHORT"


@pytest.mark.asyncio
async def test_ai_confirmation_fails_closed_when_ai_is_disabled(monkeypatch):
    engine = engine_module.TradingEngine.__new__(engine_module.TradingEngine)
    engine._ai_decision_cache = {}
    engine._ai_decision_interval_seconds = 300
    engine._positions = {}
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    monkeypatch.setattr(engine_module, "_active_futures_client", lambda: engine_module.binance_futures_client)
    monkeypatch.setattr(
        engine_module,
        "ai_service",
        SimpleNamespace(_enabled=False, _client=None),
    )

    approved, decision = await engine._ai_confirm_signal(
        "BTCUSDT", 1, 0.8, {"interval": "15m"}
    )

    assert approved is False
    assert decision["action"] == "HOLD"
