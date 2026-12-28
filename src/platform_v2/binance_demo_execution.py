"""Binance USD-M Futures Demo execution adapter. Mainnet is intentionally unsupported."""
from __future__ import annotations
import hashlib
import hmac
import time
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN
from typing import Any
from urllib.parse import urlencode
import aiohttp

class BinanceDemoExecutionError(RuntimeError):
    pass

class BinanceFuturesDemoExecution:
    BASE_URL = "https://testnet.binancefuture.com"

    def __init__(self, *, api_key: str, api_secret: str,
                 session: aiohttp.ClientSession | None = None,
                 recv_window: int = 5000):
        if not api_key or not api_secret:
            raise ValueError("Binance Futures Demo API credentials are required")
        self._api_key = api_key
        self._api_secret = api_secret.encode()
        self._session = session
        self._owns_session = session is None
        self.recv_window = recv_window
        self._filters: dict[str, dict[str, Decimal]] = {}

    async def _client(self) -> aiohttp.ClientSession:
        if self._session is None:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10),
                headers={"X-MBX-APIKEY": self._api_key},
            )
        return self._session

    async def _request(self, method: str, path: str, params: dict[str, Any] | None = None,
                       *, signed: bool = False) -> Any:
        values = dict(params or {})
        if signed:
            values["timestamp"] = int(time.time() * 1000)
            values["recvWindow"] = self.recv_window
            query = urlencode(values)
            values["signature"] = hmac.new(self._api_secret, query.encode(), hashlib.sha256).hexdigest()
        session = await self._client()
        url = self.BASE_URL + path
        async with session.request(method, url, params=values) as response:
            try:
                payload = await response.json()
            except Exception:
                payload = {"msg": "Non-JSON response"}
            if response.status >= 400:
                code = payload.get("code") if isinstance(payload, dict) else None
                message = payload.get("msg", "Binance Demo request failed") if isinstance(payload, dict) else "Binance Demo request failed"
                raise BinanceDemoExecutionError(f"HTTP {response.status} code={code}: {message}")
            return payload

    async def _symbol_filters(self, symbol: str) -> dict[str, Decimal]:
        key = symbol.upper()
        if key not in self._filters:
            info = await self._request("GET", "/fapi/v1/exchangeInfo")
            item = next((x for x in info.get("symbols", []) if x.get("symbol") == key), None)
            if not item or item.get("status") != "TRADING":
                raise BinanceDemoExecutionError("Symbol is unavailable for Futures Demo trading")
            filters = {f["filterType"]: f for f in item.get("filters", [])}
            lot = filters.get("MARKET_LOT_SIZE") or filters.get("LOT_SIZE")
            if not lot:
                raise BinanceDemoExecutionError("Exchange did not provide a market lot-size filter")
            min_notional = filters.get("MIN_NOTIONAL", {}).get("notional", "0")
            self._filters[key] = {
                "step_size": Decimal(lot["stepSize"]),
                "min_qty": Decimal(lot["minQty"]),
                "min_notional": Decimal(min_notional),
            }
        return self._filters[key]

    async def _quantity(self, symbol: str, notional: str, reference_price: str) -> Decimal:
        amount, price = Decimal(notional), Decimal(reference_price)
        if not amount.is_finite() or amount <= 0 or not price.is_finite() or price <= 0:
            raise ValueError("Order notional and reference price must be finite and positive")
        filters = await self._symbol_filters(symbol)
        raw = amount / price
        step = filters["step_size"]
        qty = (raw / step).to_integral_value(rounding=ROUND_DOWN) * step
        if qty < filters["min_qty"] or qty <= 0:
            raise BinanceDemoExecutionError("Order quantity is below the exchange minimum")
        if qty * price < filters["min_notional"]:
            raise BinanceDemoExecutionError("Order notional is below the exchange minimum")
        return qty

    async def _existing_order(self, symbol: str, client_order_id: str) -> dict[str, Any] | None:
        try:
            return await self._request("GET", "/fapi/v1/order",
                {"symbol": symbol.upper(), "origClientOrderId": client_order_id}, signed=True)
        except BinanceDemoExecutionError as exc:
            if "code=-2013" in str(exc):
                return None
            raise

    async def submit_entry(self, *, symbol: str, side: str, notional: str,
                           reference_price: str, client_order_id: str) -> dict[str, Any]:
        if side not in {"BUY", "SELL"} or not client_order_id:
            raise ValueError("Invalid order side or client order id")
        existing = await self._existing_order(symbol, client_order_id)
        if existing is not None:
            return existing
        qty = await self._quantity(symbol, notional, reference_price)
        return await self._request("POST", "/fapi/v1/order", {
            "symbol": symbol.upper(), "side": side, "type": "MARKET",
            "quantity": format(qty, "f"), "newClientOrderId": client_order_id,
            "newOrderRespType": "RESULT",
        }, signed=True)

    async def close_position(self, *, symbol: str, quantity: str,
                             reference_price: str, client_order_id: str) -> dict[str, Any]:
        qty, price = Decimal(quantity), Decimal(reference_price)
        if not qty.is_finite() or qty <= 0 or not price.is_finite() or price <= 0:
            raise ValueError("Close quantity and reference price must be finite and positive")
        if not client_order_id:
            raise ValueError("Client order id is required")
        existing = await self._existing_order(symbol, client_order_id)
        if existing is not None:
            return existing
        filters = await self._symbol_filters(symbol)
        step = filters["step_size"]
        qty = (qty / step).to_integral_value(rounding=ROUND_DOWN) * step
        if qty < filters["min_qty"] or qty <= 0:
            raise BinanceDemoExecutionError("Close quantity is below exchange minimum")
        # Determine side from the reconciled one-way position, never from AI output.
        account = await self.reconcile_account()
        if account.get("dualSidePosition", True):
            raise BinanceDemoExecutionError("Hedge mode is unsupported by this one-way reduce-only adapter")
        position = next((p for p in account["positions"]
                         if p["symbol"] == symbol.upper() and Decimal(p["positionAmt"]) != 0), None)
        if position is None or qty > abs(Decimal(position["positionAmt"])):
            raise BinanceDemoExecutionError("Reduce-only close exceeds reconciled position")
        side = "SELL" if Decimal(position["positionAmt"]) > 0 else "BUY"
        return await self._request("POST", "/fapi/v1/order", {
            "symbol": symbol.upper(), "side": side, "type": "MARKET",
            "quantity": format(qty, "f"), "reduceOnly": "true",
            "newClientOrderId": client_order_id, "newOrderRespType": "RESULT",
        }, signed=True)

    async def reconcile_account(self, symbol: str | None = None) -> dict[str, Any]:
        account = await self._request("GET", "/fapi/v2/account", signed=True)
        orders = await self._request("GET", "/fapi/v1/openOrders", signed=True)
        position_mode = await self._request("GET", "/fapi/v1/positionSide/dual", signed=True)
        start_ms = int((datetime.now(timezone.utc).timestamp() - 60) * 1000)
        recent = (await self._request("GET", "/fapi/v1/allOrders",
                                     {"symbol": symbol.upper(), "startTime": start_ms, "limit": 100}, signed=True)
                  if symbol else [])
        day_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        income = await self._request("GET", "/fapi/v1/income",
                                     {"startTime": int(day_start.timestamp() * 1000), "limit": 1000}, signed=True)
        if len(income) >= 1000:
            raise BinanceDemoExecutionError("Daily income history is truncated; risk context cannot be trusted")
        if len(recent) >= 100:
            raise BinanceDemoExecutionError("Recent order history is truncated; order-rate gate cannot be trusted")
        daily_pnl = sum((Decimal(x.get("income", "0")) for x in income
                         if x.get("incomeType") in {"REALIZED_PNL", "COMMISSION", "FUNDING_FEE"}), Decimal("0"))
        return {
            "mode": "FUTURES_DEMO",
            "reconciled": True,
            "canTrade": bool(account.get("canTrade", False)),
            "multiAssetsMargin": bool(account.get("multiAssetsMargin", True)),
            "dualSidePosition": bool(position_mode.get("dualSidePosition", True)),
            "availableBalance": account.get("availableBalance", "0"),
            "totalWalletBalance": account.get("totalWalletBalance", "0"),
            "positions": [p for p in account.get("positions", [])
                          if Decimal(p.get("positionAmt", "0")) != 0],
            "positionSettings": account.get("positions", []),
            "openOrders": orders,
            "recentOrderCount": len(recent),
            "dailyRealizedPnl": str(daily_pnl),
        }

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None
