"""Environment selection tests for Futures risk account reads."""

from src.config import settings
from src.services import risk_manager
from src.services.binance_futures_client import (
    binance_futures_demo_client,
    binance_futures_live_client,
)


def test_risk_manager_uses_demo_client_when_testnet_enabled(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    assert risk_manager._active_futures_client() is risk_manager.binance_futures_client
    assert risk_manager._active_futures_client() is binance_futures_demo_client


def test_risk_manager_uses_live_client_when_testnet_disabled(monkeypatch):
    monkeypatch.setattr(settings, "BINANCE_TESTNET", False)
    assert risk_manager._active_futures_client() is binance_futures_live_client
