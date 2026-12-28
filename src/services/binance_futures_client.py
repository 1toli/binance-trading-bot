"""Binance USDⓈ-M Futures REST client.

This client is deliberately isolated from the existing Spot client so existing
callers are not silently redirected from Spot to Futures.
"""
from __future__ import annotations

import hashlib
import hmac
import time
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import aiohttp

from src.config import settings


class BinanceFuturesAPIError(RuntimeError):
    """Raised when Binance USDⓈ-M Futures returns an API or HTTP error."""


class BinanceFuturesClient:
    """Async USDⓈ-M Futures client. Orders are demo-only while DRY_RUN is off."""

    LIVE_BASE_URL = "https://fapi.binance.com"
    DEMO_BASE_URL = "https://demo-fapi.binance.com"

    def __init__(self, environment: str = "demo") -> None:
        """Create a Futures client with credentials dedicated to one environment."""
        normalized_environment = environment.strip().lower()
        if normalized_environment not in {"demo", "live"}:
            raise ValueError("environment must be 'demo' or 'live'")
        self.environment = normalized_environment

        if self.environment == "demo":
            # Legacy BINANCE_API_* values are compatibility-only for Demo.
            raw_key = settings.BINANCE_DEMO_API_KEY or settings.BINANCE_API_KEY
            raw_secret = settings.BINANCE_DEMO_API_SECRET or settings.BINANCE_API_SECRET
            self.base_url = self.DEMO_BASE_URL
        else:
            # Live never falls back to Demo or legacy shared credentials.
            raw_key = settings.BINANCE_LIVE_API_KEY
            raw_secret = settings.BINANCE_LIVE_API_SECRET
            self.base_url = self.LIVE_BASE_URL

        self.api_key = (raw_key or "").strip() or None
        self.api_secret = (raw_secret or "").strip() or None
        self.session: Optional[aiohttp.ClientSession] = None
        self.recv_window = 5000

    async def _get_session(self) -> aiohttp.ClientSession:
        if self.session is None or self.session.closed:
            timeout = aiohttp.ClientTimeout(total=15)
            self.session = aiohttp.ClientSession(timeout=timeout)
        return self.session

    def _signed_params(self, params: Dict[str, Any]) -> Dict[str, Any]:
        if not self.api_key or not self.api_secret:
            raise RuntimeError("Binance Futures API credentials are not configured")
        payload = dict(params)
        payload.setdefault("recvWindow", self.recv_window)
        payload["timestamp"] = int(time.time() * 1000)
        query = urlencode(payload, doseq=True)
        payload["signature"] = hmac.new(
            self.api_secret.encode("utf-8"),
            query.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return payload

    async def _request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        signed: bool = False,
    ) -> Any:
        session = await self._get_session()
        payload = dict(params or {})
        headers: Dict[str, str] = {}
        if self.api_key:
            headers["X-MBX-APIKEY"] = self.api_key
        if signed:
            payload = self._signed_params(payload)

        # Send the exact encoded query string that was signed. Letting aiohttp
        # re-encode a dict can cause Binance -1022 signature mismatches.
        request_url = f"{self.base_url}{endpoint}"
        request_params = payload
        if signed:
            request_url = f"{request_url}?{urlencode(payload, doseq=True)}"
            request_params = None

        async with session.request(
            method.upper(),
            request_url,
            params=request_params,
            headers=headers,
        ) as response:
            try:
                data = await response.json(content_type=None)
            except Exception:
                data = await response.text()
            if response.status >= 400:
                raise BinanceFuturesAPIError(
                    f"Binance Futures HTTP {response.status}: {data}"
                )
            if isinstance(data, dict) and "code" in data and data.get("code", 0) < 0:
                raise BinanceFuturesAPIError(f"Binance Futures API error: {data}")
            return data

    # Public market data
    async def ping(self) -> Dict[str, Any]:
        return await self._request("GET", "/fapi/v1/ping")

    async def get_server_time(self) -> Dict[str, Any]:
        return await self._request("GET", "/fapi/v1/time")

    async def get_exchange_info(self) -> Dict[str, Any]:
        return await self._request("GET", "/fapi/v1/exchangeInfo")

    async def get_ticker_price(self, symbol: Optional[str] = None) -> Any:
        params = {"symbol": symbol} if symbol else {}
        return await self._request("GET", "/fapi/v2/ticker/price", params)

    async def get_order_book(
        self, symbol: str, limit: int = 20
    ) -> Dict[str, Any]:
        if limit not in {5, 10, 20, 50, 100, 500, 1000}:
            raise ValueError("limit must be one of 5, 10, 20, 50, 100, 500, 1000")
        return await self._request(
            "GET",
            "/fapi/v1/depth",
            {"symbol": symbol.upper(), "limit": limit},
        )

    async def get_klines(
        self, symbol: str, interval: str = "15m", limit: int = 500
    ) -> List[List[Any]]:
        if not 1 <= limit <= 1500:
            raise ValueError("limit must be between 1 and 1500")
        return await self._request(
            "GET",
            "/fapi/v1/klines",
            {"symbol": symbol.upper(), "interval": interval, "limit": limit},
        )

    # Signed account and position data
    async def get_account_info(self) -> Dict[str, Any]:
        return await self._request("GET", "/fapi/v2/account", signed=True)

    async def get_balance(self) -> List[Dict[str, Any]]:
        return await self._request("GET", "/fapi/v2/balance", signed=True)

    async def get_positions(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        params = {"symbol": symbol.upper()} if symbol else {}
        return await self._request(
            "GET", "/fapi/v2/positionRisk", params=params, signed=True
        )

    async def get_position_mode(self) -> Dict[str, Any]:
        """Return whether the account is in Hedge Mode (dualSidePosition)."""
        return await self._request(
            "GET", "/fapi/v1/positionSide/dual", signed=True
        )

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        params = {"symbol": symbol.upper()} if symbol else {}
        return await self._request(
            "GET", "/fapi/v1/openOrders", params=params, signed=True
        )

    async def get_all_orders(
        self, symbol: str, limit: int = 20
    ) -> List[Dict[str, Any]]:
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        return await self._request(
            "GET",
            "/fapi/v1/allOrders",
            {"symbol": symbol.upper(), "limit": limit},
            signed=True,
        )

    async def get_ticker_24h(self, symbol: Optional[str] = None) -> Any:
        params = {"symbol": symbol.upper()} if symbol else {}
        return await self._request("GET", "/fapi/v1/ticker/24hr", params)

    async def get_order(
        self, symbol: str, order_id: Optional[int] = None,
        orig_client_order_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {"symbol": symbol.upper()}
        if order_id is not None:
            params["orderId"] = order_id
        if orig_client_order_id:
            params["origClientOrderId"] = orig_client_order_id
        if order_id is None and not orig_client_order_id:
            raise ValueError("order_id or orig_client_order_id is required")
        return await self._request("GET", "/fapi/v1/order", params, signed=True)

    # User data stream lifecycle (API-key header; these endpoints are not HMAC signed).
    async def create_listen_key(self) -> str:
        if not self.api_key:
            raise RuntimeError("Binance Futures API key is not configured")
        result = await self._request("POST", "/fapi/v1/listenKey")
        listen_key = result.get("listenKey") if isinstance(result, dict) else None
        if not listen_key:
            raise BinanceFuturesAPIError(f"Invalid listenKey response: {result}")
        return str(listen_key)

    async def keepalive_listen_key(self, listen_key: str) -> Dict[str, Any]:
        if not listen_key:
            raise ValueError("listen_key is required")
        return await self._request("PUT", "/fapi/v1/listenKey", {"listenKey": listen_key})

    async def close_listen_key(self, listen_key: str) -> Dict[str, Any]:
        if not listen_key:
            raise ValueError("listen_key is required")
        return await self._request("DELETE", "/fapi/v1/listenKey", {"listenKey": listen_key})

    # Demo order execution only. Live execution is intentionally blocked here.
    async def create_order(
        self,
        symbol: str,
        side: str,
        order_type: str,
        quantity: Decimal,
        price: Optional[Decimal] = None,
        time_in_force: str = "GTC",
        reduce_only: bool = False,
        position_side: Optional[str] = None,
        client_order_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        if self.environment != "demo":
            raise RuntimeError(
                "Live Futures order submission is disabled in this build; "
                "the Live client is read-only."
            )
        if settings.DRY_RUN:
            raise RuntimeError("DRY_RUN is enabled: order submission is blocked")
        if not settings.BINANCE_TESTNET:
            raise RuntimeError(
                "Live Futures orders are blocked: Demo Futures orders are disabled "
                "while BINANCE_TESTNET is false."
            )
        if side.upper() not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        if order_type.upper() not in {"MARKET", "LIMIT"}:
            raise ValueError("order_type must be MARKET or LIMIT")
        try:
            qty = Decimal(str(quantity))
        except (InvalidOperation, TypeError):
            raise ValueError("quantity must be a valid positive decimal")
        if not qty.is_finite() or qty <= 0:
            raise ValueError("quantity must be a valid positive decimal")

        params: Dict[str, Any] = {
            "symbol": symbol.upper(),
            "side": side.upper(),
            "type": order_type.upper(),
            "quantity": format(qty, "f"),
            "newOrderRespType": "RESULT",
        }
        if order_type.upper() == "LIMIT":
            if price is None:
                raise ValueError("price is required for LIMIT orders")
            px = Decimal(str(price))
            if not px.is_finite() or px <= 0:
                raise ValueError("price must be a valid positive decimal")
            params["price"] = format(px, "f")
            params["timeInForce"] = time_in_force.upper()
        if reduce_only:
            params["reduceOnly"] = "true"
        if position_side:
            if position_side.upper() not in {"BOTH", "LONG", "SHORT"}:
                raise ValueError("position_side must be BOTH, LONG, or SHORT")
            params["positionSide"] = position_side.upper()
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        return await self._request("POST", "/fapi/v1/order", params, signed=True)

    async def create_protective_stop(
        self,
        symbol: str,
        side: str,
        stop_price: Decimal,
        order_type: str = "STOP_MARKET",
        working_type: str = "MARK_PRICE",
        client_order_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Place a Demo-only exchange-side close-all protective trigger order.

        Binance closePosition trigger orders must not include quantity or
        reduceOnly. This method intentionally supports only one-way mode
        semantics and remains unavailable for Live accounts.
        """
        if self.environment != "demo":
            raise RuntimeError(
                "Live Futures protective orders are disabled in this build."
            )
        if settings.DRY_RUN:
            raise RuntimeError("DRY_RUN is enabled: protective order submission is blocked")
        if not settings.BINANCE_TESTNET:
            raise RuntimeError("Demo protective orders are blocked while BINANCE_TESTNET is false.")
        normalized_side = side.upper()
        normalized_type = order_type.upper()
        normalized_working_type = working_type.upper()
        if normalized_side not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        if normalized_type not in {"STOP_MARKET", "TAKE_PROFIT_MARKET"}:
            raise ValueError("protective order_type must be STOP_MARKET or TAKE_PROFIT_MARKET")
        if normalized_working_type not in {"MARK_PRICE", "CONTRACT_PRICE"}:
            raise ValueError("working_type must be MARK_PRICE or CONTRACT_PRICE")
        try:
            trigger = Decimal(str(stop_price))
        except (InvalidOperation, TypeError):
            raise ValueError("stop_price must be a valid positive decimal")
        if not trigger.is_finite() or trigger <= 0:
            raise ValueError("stop_price must be a valid positive decimal")

        params: Dict[str, Any] = {
            "symbol": symbol.upper(),
            "side": normalized_side,
            "type": normalized_type,
            "stopPrice": format(trigger, "f"),
            "closePosition": "true",
            "workingType": normalized_working_type,
            "newOrderRespType": "RESULT",
        }
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        return await self._request("POST", "/fapi/v1/order", params, signed=True)

    async def cancel_order(self, symbol: str, order_id: int) -> Dict[str, Any]:
        if self.environment != "demo":
            raise RuntimeError("Live Futures order cancellation is disabled; Live client is read-only.")
        if settings.DRY_RUN:
            raise RuntimeError("DRY_RUN is enabled: order cancellation is blocked")
        if not settings.BINANCE_TESTNET:
            raise RuntimeError("Demo Futures order cancellation is blocked while BINANCE_TESTNET is false.")
        return await self._request(
            "DELETE",
            "/fapi/v1/order",
            {"symbol": symbol.upper(), "orderId": order_id},
            signed=True,
        )

    async def close(self) -> None:
        if self.session and not self.session.closed:
            await self.session.close()


# The application remains wired to Demo by default. The Live client is
# intentionally separate and read-only until the complete live safety system
# has been implemented and independently tested.
binance_futures_demo_client = BinanceFuturesClient(environment="demo")
binance_futures_live_client = BinanceFuturesClient(environment="live")
binance_futures_client = binance_futures_demo_client
