"""Trading engine Futures environment selection tests."""

from src.config import settings
import importlib

trading_engine = importlib.import_module("src.engines.trading_engine")
from src.services.binance_futures_client import (
    binance_futures_demo_client,
    binance_futures_live_client,
)


def test_engine_uses_demo_client_when_testnet_enabled(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    assert trading_engine._active_futures_client() is binance_futures_demo_client


def test_engine_uses_live_client_when_testnet_disabled(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", False)
    assert trading_engine._active_futures_client() is binance_futures_live_client
