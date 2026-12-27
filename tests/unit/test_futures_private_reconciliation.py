"""Tests for periodic USDⓈ-M Futures private account reconciliation."""

import importlib

import pytest

from src.engines.data_engine import DataEngine

data_engine_module = importlib.import_module('src.engines.data_engine')
from src.services.binance_futures_client import binance_futures_client
from src.config import settings


@pytest.mark.asyncio
async def test_rest_reconciliation_refreshes_account_and_open_orders(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    monkeypatch.setattr(data_engine_module, "_active_futures_client", lambda: binance_futures_client)
    engine = DataEngine()
    account = {
        "availableBalance": "87.5",
        "totalMarginBalance": "100",
        "assets": [{"asset": "USDT", "walletBalance": "95", "availableBalance": "87.5"}],
        "positions": [],
    }
    orders = [{"symbol": "BTCUSDT", "orderId": 7, "status": "NEW"}]

    async def fake_account():
        return account

    async def fake_orders():
        return orders

    monkeypatch.setattr(binance_futures_client, "get_account_info", fake_account)
    monkeypatch.setattr(binance_futures_client, "get_open_orders", fake_orders)

    await engine._reconcile_private_state()

    assert engine._latest_account_snapshot == account
    assert engine._latest_open_orders == orders
    status = engine.get_private_status()
    assert status["account"]["availableBalance"] == "87.5"
    assert status["last_reconciled_at"] is not None
    assert status["last_event_at"] is None


@pytest.mark.asyncio
async def test_periodic_reconciliation_refreshes_account_without_fetching_orders_each_minute(monkeypatch):
    engine = DataEngine()
    engine._running = True
    engine.private_ws = object()
    calls = []

    async def fake_sleep(_seconds):
        if calls:
            engine._running = False

    async def fake_reconcile(include_orders=True):
        calls.append(include_orders)

    monkeypatch.setattr(data_engine_module.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(engine, "_reconcile_private_state", fake_reconcile)

    await engine._private_reconcile_loop()

    assert calls == [False]
