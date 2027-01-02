"""Unit tests for the isolated USDⓈ-M Futures client."""

from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from src.config import settings
from src.services.binance_futures_client import BinanceFuturesClient


class TestFuturesEndpoints:
    async def test_ticker_uses_usdm_futures_endpoint(self):
        client = BinanceFuturesClient()
        client._request = AsyncMock(return_value={"symbol": "BTCUSDT", "price": "50000"})
        result = await client.get_ticker_price("BTCUSDT")
        assert result["symbol"] == "BTCUSDT"
        client._request.assert_awaited_once_with(
            "GET", "/fapi/v2/ticker/price", {"symbol": "BTCUSDT"}
        )

    async def test_klines_validate_limit_before_request(self):
        client = BinanceFuturesClient()
        client._request = AsyncMock()
        with pytest.raises(ValueError):
            await client.get_klines("BTCUSDT", limit=1501)
        client._request.assert_not_awaited()

    async def test_order_book_validates_supported_limit(self):
        client = BinanceFuturesClient()
        client._request = AsyncMock()
        with pytest.raises(ValueError):
            await client.get_order_book("BTCUSDT", limit=25)
        client._request.assert_not_awaited()


class TestFuturesOrderSafety:
    async def test_dry_run_blocks_order_submission(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", True)
        monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
        client = BinanceFuturesClient()
        client._request = AsyncMock()

        with pytest.raises(RuntimeError, match="DRY_RUN"):
            await client.create_order(
                "BTCUSDT", "BUY", "MARKET", Decimal("0.001")
            )
        client._request.assert_not_awaited()

    async def test_live_mode_blocks_order_submission(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        monkeypatch.setattr(settings, "BINANCE_TESTNET", False)
        client = BinanceFuturesClient()
        client._request = AsyncMock()

        with pytest.raises(RuntimeError, match="Live Futures orders are blocked"):
            await client.create_order(
                "BTCUSDT", "BUY", "MARKET", Decimal("0.001")
            )
        client._request.assert_not_awaited()

    async def test_invalid_side_is_rejected_before_request(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
        client = BinanceFuturesClient()
        client._request = AsyncMock()

        with pytest.raises(ValueError, match="side must be BUY or SELL"):
            await client.create_order(
                "BTCUSDT", "HOLD", "MARKET", Decimal("0.001")
            )
        client._request.assert_not_awaited()
