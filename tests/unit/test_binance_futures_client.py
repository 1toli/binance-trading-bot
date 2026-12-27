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

class TestFuturesProtectiveOrders:
    async def test_demo_protective_stop_uses_close_position_and_mark_price(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
        client = BinanceFuturesClient(environment="demo")
        client._request = AsyncMock(return_value={"orderId": 77, "status": "NEW"})

        result = await client.create_protective_stop(
            "BTCUSDT", "SELL", Decimal("62000")
        )

        assert result["orderId"] == 77
        client._request.assert_awaited_once_with(
            "POST",
            "/fapi/v1/order",
            {
                "symbol": "BTCUSDT",
                "side": "SELL",
                "type": "STOP_MARKET",
                "stopPrice": "62000",
                "closePosition": "true",
                "workingType": "MARK_PRICE",
                "newOrderRespType": "RESULT",
            },
            signed=True,
        )

    async def test_dry_run_blocks_protective_stop(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", True)
        monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
        client = BinanceFuturesClient(environment="demo")
        client._request = AsyncMock()

        with pytest.raises(RuntimeError, match="DRY_RUN"):
            await client.create_protective_stop(
                "BTCUSDT", "SELL", Decimal("62000")
            )
        client._request.assert_not_awaited()

    async def test_live_protective_stop_remains_blocked(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        client = BinanceFuturesClient(environment="live")
        client._request = AsyncMock()

        with pytest.raises(RuntimeError, match="Live Futures protective orders are disabled"):
            await client.create_protective_stop(
                "BTCUSDT", "SELL", Decimal("62000")
            )
        client._request.assert_not_awaited()

    async def test_invalid_protective_stop_is_rejected(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
        client = BinanceFuturesClient(environment="demo")
        client._request = AsyncMock()

        with pytest.raises(ValueError, match="stop_price"):
            await client.create_protective_stop(
                "BTCUSDT", "SELL", Decimal("0")
            )
        client._request.assert_not_awaited()


class TestFuturesRequestSigning:
    def test_credentials_are_trimmed(self, monkeypatch):
        monkeypatch.setattr(settings, "BINANCE_API_KEY", "  demo-key  ")
        monkeypatch.setattr(settings, "BINANCE_API_SECRET", "  demo-secret  ")
        client = BinanceFuturesClient()
        assert client.api_key == "demo-key"
        assert client.api_secret == "demo-secret"

    def test_signed_params_use_hmac_sha256_over_encoded_query(self, monkeypatch):
        import hashlib
        import hmac
        from urllib.parse import urlencode

        monkeypatch.setattr(settings, "BINANCE_API_KEY", "demo-key")
        monkeypatch.setattr(settings, "BINANCE_API_SECRET", " demo-secret ")
        client = BinanceFuturesClient()
        signed = client._signed_params({"symbol": "BTCUSDT", "origClientOrderId": "mobile test"})
        signature = signed.pop("signature")
        expected = hmac.new(
            b"demo-secret",
            urlencode(signed, doseq=True).encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        assert signature == expected


class TestFuturesEnvironmentIsolation:
    def test_demo_client_uses_demo_credentials_and_endpoint(self, monkeypatch):
        monkeypatch.setattr(settings, "BINANCE_DEMO_API_KEY", " demo-key ")
        monkeypatch.setattr(settings, "BINANCE_DEMO_API_SECRET", " demo-secret ")
        monkeypatch.setattr(settings, "BINANCE_LIVE_API_KEY", "live-key")
        monkeypatch.setattr(settings, "BINANCE_LIVE_API_SECRET", "live-secret")
        monkeypatch.setattr(settings, "BINANCE_API_KEY", "legacy-key")
        monkeypatch.setattr(settings, "BINANCE_API_SECRET", "legacy-secret")

        from src.services.binance_futures_client import BinanceFuturesClient
        client = BinanceFuturesClient(environment="demo")

        assert client.api_key == "demo-key"
        assert client.api_secret == "demo-secret"
        assert client.base_url == BinanceFuturesClient.DEMO_BASE_URL

    def test_live_client_never_falls_back_to_demo_or_legacy_credentials(self, monkeypatch):
        monkeypatch.setattr(settings, "BINANCE_DEMO_API_KEY", "demo-key")
        monkeypatch.setattr(settings, "BINANCE_DEMO_API_SECRET", "demo-secret")
        monkeypatch.setattr(settings, "BINANCE_LIVE_API_KEY", None)
        monkeypatch.setattr(settings, "BINANCE_LIVE_API_SECRET", None)
        monkeypatch.setattr(settings, "BINANCE_API_KEY", "legacy-key")
        monkeypatch.setattr(settings, "BINANCE_API_SECRET", "legacy-secret")

        from src.services.binance_futures_client import BinanceFuturesClient
        client = BinanceFuturesClient(environment="live")

        assert client.api_key is None
        assert client.api_secret is None
        assert client.base_url == BinanceFuturesClient.LIVE_BASE_URL

    async def test_live_client_cannot_submit_or_cancel_orders(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        client = BinanceFuturesClient(environment="live")
        client._request = AsyncMock()

        with pytest.raises(RuntimeError, match="Live Futures order submission is disabled"):
            await client.create_order("BTCUSDT", "BUY", "MARKET", Decimal("0.001"))
        with pytest.raises(RuntimeError, match="Live Futures order cancellation is disabled"):
            await client.cancel_order("BTCUSDT", 123)
        client._request.assert_not_awaited()

    def test_unknown_environment_is_rejected(self):
        with pytest.raises(ValueError, match="environment must be"):
            BinanceFuturesClient(environment="test")
