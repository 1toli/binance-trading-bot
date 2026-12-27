"""Tests for the Live account read-only verification route."""
from unittest.mock import AsyncMock

import pytest

from src.api import live_account_routes as routes


@pytest.mark.asyncio
async def test_live_check_reports_missing_credentials_without_network(monkeypatch):
    monkeypatch.setattr(routes.settings, "BINANCE_LIVE_API_KEY", None)
    monkeypatch.setattr(routes.settings, "BINANCE_LIVE_API_SECRET", None)
    routes.binance_futures_live_client.get_account_info = AsyncMock()

    result = await routes.check_live_account(user=None)

    assert result["configured"] is False
    assert result["connected"] is False
    assert result["read_only_check"] is True
    routes.binance_futures_live_client.get_account_info.assert_not_awaited()


@pytest.mark.asyncio
async def test_live_check_reads_account_without_order_actions(monkeypatch):
    monkeypatch.setattr(routes.settings, "BINANCE_LIVE_API_KEY", "live-key")
    monkeypatch.setattr(routes.settings, "BINANCE_LIVE_API_SECRET", "live-secret")
    routes.binance_futures_live_client.get_account_info = AsyncMock(return_value={
        "canTrade": True,
        "totalWalletBalance": "125.50",
        "availableBalance": "100.25",
    })

    result = await routes.check_live_account(user=None)

    assert result["configured"] is True
    assert result["connected"] is True
    assert result["can_trade"] is True
    assert result["total_wallet_balance"] == "125.50"
    assert result["available_balance"] == "100.25"
    assert result["read_only_check"] is True
    routes.binance_futures_live_client.get_account_info.assert_awaited_once()


@pytest.mark.asyncio
async def test_live_check_hides_exchange_error_details(monkeypatch):
    monkeypatch.setattr(routes.settings, "BINANCE_LIVE_API_KEY", "live-key")
    monkeypatch.setattr(routes.settings, "BINANCE_LIVE_API_SECRET", "live-secret")
    routes.binance_futures_live_client.get_account_info = AsyncMock(
        side_effect=RuntimeError("private-key-secret-must-not-leak")
    )

    with pytest.raises(Exception) as exc:
        await routes.check_live_account(user=None)

    assert "private-key-secret-must-not-leak" not in str(exc.value)
