"""Regression tests for Binance USD-M Futures WebSocket environment URLs."""

from src.config import settings


def test_demo_futures_stream_hosts_match_demo_rest_environment(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)

    assert settings.BINANCE_FUTURES_WS_URL == "wss://demo-fstream.binance.com"
    assert settings.BINANCE_FUTURES_PRIVATE_WS_URL == "wss://demo-fstream.binance.com"


def test_production_futures_streams_use_separated_routes(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", False)

    assert settings.BINANCE_FUTURES_WS_URL == "wss://fstream.binance.com/market"
    assert settings.BINANCE_FUTURES_PRIVATE_WS_URL == "wss://fstream.binance.com/private/ws"

