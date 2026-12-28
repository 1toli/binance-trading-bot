"""Tests for the USDⓈ-M Futures private user-stream cache."""

import json

import pytest

from src.engines.data_engine import DataEngine
from src.services.binance_futures_client import binance_futures_client
from src.config import settings


@pytest.mark.asyncio
async def test_order_stream_updates_open_order_snapshot(monkeypatch):
    engine = DataEngine()
    engine._latest_open_orders = [
        {"symbol": "BTCUSDT", "orderId": 10, "status": "NEW"},
        {"symbol": "ETHUSDT", "orderId": 20, "status": "NEW"},
    ]

    await engine._handle_private_message(json.dumps({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1700000000000,
        "T": 1700000000000,
        "o": {
            "s": "BTCUSDT",
            "i": 10,
            "c": "client-10",
            "S": "BUY",
            "o": "LIMIT",
            "X": "FILLED",
            "q": "0.01",
            "z": "0.01",
            "ap": "50000",
            "p": "49900",
            "R": False,
        },
    }))

    assert len(engine._latest_open_orders) == 1
    assert engine._latest_open_orders[0]["symbol"] == "ETHUSDT"
    assert engine._latest_order_event["o"]["X"] == "FILLED"


@pytest.mark.asyncio
async def test_new_order_stream_event_adds_open_order():
    engine = DataEngine()

    await engine._handle_private_message(json.dumps({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1700000000000,
        "o": {
            "s": "BTCUSDT",
            "i": 123,
            "c": "client-123",
            "S": "BUY",
            "o": "LIMIT",
            "X": "NEW",
            "q": "0.01",
            "z": "0",
            "ap": "0",
            "p": "49000",
            "R": False,
        },
    }))

    assert len(engine._latest_open_orders) == 1
    assert engine._latest_open_orders[0]["orderId"] == 123
    assert engine._latest_open_orders[0]["status"] == "NEW"


@pytest.mark.asyncio
async def test_account_update_merges_incremental_balances_and_positions():
    engine = DataEngine()
    engine._latest_account_snapshot = {
        "assets": [{"asset": "USDT", "walletBalance": "100"}],
        "positions": [{
            "symbol": "BTCUSDT",
            "positionSide": "BOTH",
            "positionAmt": "0",
            "entryPrice": "0",
        }],
    }

    await engine._handle_private_message(json.dumps({
        "e": "ACCOUNT_UPDATE",
        "E": 1700000000000,
        "a": {
            "B": [{"a": "USDT", "wb": "125.5", "cw": "120"}],
            "P": [{
                "s": "BTCUSDT",
                "pa": "0.002",
                "ep": "50000",
                "up": "3.2",
                "ps": "BOTH",
            }],
        },
    }))

    assert engine._latest_account_snapshot["assets"][0]["walletBalance"] == "125.5"
    position = engine._latest_account_snapshot["positions"][0]
    assert position["positionAmt"] == "0.002"
    assert position["entryPrice"] == "50000"
    assert position["unrealizedProfit"] == "3.2"
    assert engine._latest_account_snapshot["totalUnrealizedProfit"] == "3.2"


@pytest.mark.asyncio
async def test_listen_key_expired_requests_reconnect():
    engine = DataEngine()

    reconnect = await engine._handle_private_message(json.dumps({
        "e": "listenKeyExpired",
        "E": 1700000000000,
    }))

    assert reconnect is True


def test_private_status_does_not_expose_credentials(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    monkeypatch.setattr(binance_futures_client, "api_key", "private-key")
    monkeypatch.setattr(binance_futures_client, "api_secret", "private-secret")
    status = DataEngine().get_private_status()

    assert status["enabled"] is True
    assert "api_key" not in status
    assert "api_secret" not in status
    assert "private-key" not in json.dumps(status)
    assert "private-secret" not in json.dumps(status)
