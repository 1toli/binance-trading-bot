"""Data engine Futures environment routing tests."""

from src.config import settings
from src.engines import data_engine
from src.services.binance_futures_client import (
    binance_futures_demo_client,
    binance_futures_live_client,
)


def test_data_engine_uses_demo_client_when_testnet_enabled(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    assert data_engine._active_futures_client() is binance_futures_demo_client


def test_data_engine_uses_live_client_when_testnet_disabled(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", False)
    assert data_engine._active_futures_client() is binance_futures_live_client


def test_demo_private_stream_url_uses_ws_path(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    monkeypatch.setattr(
        settings,
        "BINANCE_FUTURES_PRIVATE_WS_URL",
        "wss://demo-fstream.binance.com",
    )
    assert data_engine._private_stream_url("demo-key") == (
        "wss://demo-fstream.binance.com/ws/demo-key"
    )


def test_live_private_stream_url_does_not_duplicate_ws_segment(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", False)
    monkeypatch.setattr(
        settings,
        "BINANCE_FUTURES_PRIVATE_WS_URL",
        "wss://fstream.binance.com/private/ws",
    )
    assert data_engine._private_stream_url("live-key") == (
        "wss://fstream.binance.com/private/ws/live-key"
    )
