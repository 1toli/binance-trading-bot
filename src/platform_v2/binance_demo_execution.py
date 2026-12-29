"""Binance USD-M Futures Demo execution adapter. Mainnet is intentionally unsupported."""
from __future__ import annotations
import hashlib
import hmac
import re
import time
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from typing import Any
from urllib.parse import urlencode
import aiohttp

class BinanceDemoExecutionError(RuntimeError):
    pass

class BinanceFuturesDemoExecution:
    BASE_URL = "https://demo-fapi.binance.com"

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
            price_filter = filters.get("PRICE_FILTER")
            if not price_filter:
                raise BinanceDemoExecutionError("Exchange did not provide a price filter")
            self._filters[key] = {
                "step_size": Decimal(lot["stepSize"]),
                "min_qty": Decimal(lot["minQty"]),
                "min_notional": Decimal(min_notional),
                "tick_size": Decimal(price_filter["tickSize"]),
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
        result = await self._request("POST", "/fapi/v1/order", {
            "symbol": symbol.upper(), "side": side, "type": "MARKET",
            "quantity": format(qty, "f"), "reduceOnly": "true",
            "newClientOrderId": client_order_id, "newOrderRespType": "RESULT",
        }, signed=True)
        await self._cancel_v2_protection_if_flat(symbol)
        return result

    async def reconcile_account(self, symbol: str | None = None) -> dict[str, Any]:
        account = await self._request("GET", "/fapi/v2/account", signed=True)
        orders = await self._request("GET", "/fapi/v1/openOrders",
                                    {"symbol": symbol.upper()} if symbol else {}, signed=True)
        algo_orders = await self._request("GET", "/fapi/v1/openAlgoOrders",
                                          {"symbol": symbol.upper()} if symbol else {}, signed=True)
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
        pending_order_count = sum(1 for order in recent
                                  if order.get("status") in {"NEW", "PARTIALLY_FILLED"})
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
            "openAlgoOrders": algo_orders,
            "recentOrderCount": len(recent),
            "pendingOrderCount": pending_order_count,
            "dailyRealizedPnl": str(daily_pnl),
        }



    async def cancel_open_entries(self, *, symbol: str) -> list[str]:
        """Cancel only this platform's pending entry orders; preserve protection and close orders."""
        account = await self.reconcile_account(symbol=symbol)
        cancelled: list[str] = []
        for order in account.get("openOrders", []):
            client_id = str(order.get("clientOrderId", ""))
            if client_id.startswith("v2_"):
                result = await self._request("DELETE", "/fapi/v1/order", {
                    "symbol": symbol.upper(), "origClientOrderId": client_id,
                }, signed=True)
                if not isinstance(result, dict) or result.get("status") not in {
                    "CANCELED", "CANCELLED", "EXPIRED", "FILLED"
                }:
                    raise BinanceDemoExecutionError(
                        "Could not confirm cancellation of a pending V2 entry order"
                    )
                cancelled.append(client_id)
        return cancelled

    async def prepare_symbol(self, *, symbol: str, leverage: Decimal) -> dict[str, Any]:
        """Set isolated margin and leverage only when the symbol has no exposure or orders."""
        if not leverage.is_finite() or leverage < 1 or leverage != leverage.to_integral_value():
            raise ValueError("Futures leverage must be a positive integer")
        account = await self.reconcile_account(symbol=symbol)
        if account.get("dualSidePosition", True):
            raise BinanceDemoExecutionError("Set the Demo account to one-way position mode before authorization")
        if account.get("multiAssetsMargin", True):
            raise BinanceDemoExecutionError("Disable Demo multi-assets margin before authorization")
        settings = next((p for p in account["positionSettings"]
                         if p.get("symbol") == symbol.upper()), None)
        if settings is None:
            raise BinanceDemoExecutionError("Exchange did not return settings for this symbol")
        has_position = any(p.get("symbol") == symbol.upper()
                           and Decimal(str(p.get("positionAmt", "0"))) != 0
                           for p in account["positions"])
        has_orders = bool(account.get("openOrders")) or bool(account.get("openAlgoOrders"))
        if has_position or has_orders:
            if settings.get("marginType") != "isolated" or Decimal(str(settings.get("leverage"))) != leverage:
                raise BinanceDemoExecutionError(
                    "Existing exposure/orders prevent safe automatic margin/leverage preparation"
                )
            return {"symbol": symbol.upper(), "marginType": "isolated",
                    "leverage": str(leverage), "prepared": True, "changed": False}

        if settings.get("marginType") != "isolated":
            await self._request("POST", "/fapi/v1/marginType", {
                "symbol": symbol.upper(), "marginType": "ISOLATED",
            }, signed=True)
        if Decimal(str(settings.get("leverage"))) != leverage:
            await self._request("POST", "/fapi/v1/leverage", {
                "symbol": symbol.upper(), "leverage": int(leverage),
            }, signed=True)
        verified = await self.reconcile_account(symbol=symbol)
        final_settings = next((p for p in verified["positionSettings"]
                               if p.get("symbol") == symbol.upper()), None)
        if (final_settings is None or final_settings.get("marginType") != "isolated"
                or Decimal(str(final_settings.get("leverage"))) != leverage):
            raise BinanceDemoExecutionError("Could not verify isolated margin and configured leverage")
        return {"symbol": symbol.upper(), "marginType": "isolated",
                "leverage": str(leverage), "prepared": True, "changed": True}

    async def open_algo_orders(self, symbol: str) -> list[dict[str, Any]]:
        result = await self._request("GET", "/fapi/v1/openAlgoOrders",
                                     {"symbol": symbol.upper()}, signed=True)
        if not isinstance(result, list):
            raise BinanceDemoExecutionError("Unexpected open algo-order response")
        return result

    async def _cancel_algo_order(self, symbol: str, client_algo_id: str) -> dict[str, Any]:
        result = await self._request("DELETE", "/fapi/v1/algoOrder", {
            "symbol": symbol.upper(), "clientAlgoId": client_algo_id,
        }, signed=True)
        if not isinstance(result, dict) or result.get("code") is not None:
            raise BinanceDemoExecutionError("Could not confirm protective algo-order cancellation")
        return result

    async def _cancel_v2_protection_if_flat(self, symbol: str) -> None:
        account = await self.reconcile_account(symbol=symbol)
        position = next((p for p in account["positions"]
                         if p["symbol"] == symbol.upper() and Decimal(p["positionAmt"]) != 0), None)
        if position is not None:
            return
        for order in account.get("openAlgoOrders", []):
            client_id = str(order.get("clientAlgoId", ""))
            if client_id.startswith("v2p_"):
                await self._cancel_algo_order(symbol, client_id)

    async def protect_position(self, *, symbol: str, stop_loss_pct: Decimal,
                               take_profit_pct: Decimal,
                               client_order_id_prefix: str) -> dict[str, Any]:
        """Attach and verify close-all stop and take-profit algo orders to a real position."""
        if (not stop_loss_pct.is_finite() or not take_profit_pct.is_finite()
                or stop_loss_pct <= 0 or take_profit_pct <= 0
                or stop_loss_pct >= 1 or take_profit_pct >= 1):
            raise ValueError("Protection percentages must be finite and between zero and one")
        if not client_order_id_prefix or len(client_order_id_prefix) > 32:
            raise ValueError("Protection client id prefix must contain 1 to 32 characters")
        if not all(ch.isalnum() or ch in "_-" for ch in client_order_id_prefix):
            raise ValueError("Protection client id prefix contains invalid characters")

        account = await self.reconcile_account(symbol=symbol)
        if account.get("dualSidePosition", True):
            raise BinanceDemoExecutionError("Protection orders require one-way position mode")
        position = next((p for p in account["positions"]
                         if p["symbol"] == symbol.upper() and Decimal(p["positionAmt"]) != 0), None)
        if position is None:
            raise BinanceDemoExecutionError("No reconciled position exists to protect")
        amount = Decimal(position["positionAmt"])
        entry = Decimal(position.get("entryPrice", "0"))
        if not entry.is_finite() or entry <= 0:
            raise BinanceDemoExecutionError("Exchange position entry price is invalid")
        filters = await self._symbol_filters(symbol)
        tick = filters["tick_size"]
        if not tick.is_finite() or tick <= 0:
            raise BinanceDemoExecutionError("Exchange price tick size is invalid")

        is_long = amount > 0
        side = "SELL" if is_long else "BUY"
        if is_long:
            stop_raw = entry * (Decimal("1") - stop_loss_pct)
            take_raw = entry * (Decimal("1") + take_profit_pct)
            stop_price = (stop_raw / tick).to_integral_value(rounding=ROUND_DOWN) * tick
            take_price = (take_raw / tick).to_integral_value(rounding=ROUND_UP) * tick
        else:
            stop_raw = entry * (Decimal("1") + stop_loss_pct)
            take_raw = entry * (Decimal("1") - take_profit_pct)
            stop_price = (stop_raw / tick).to_integral_value(rounding=ROUND_UP) * tick
            take_price = (take_raw / tick).to_integral_value(rounding=ROUND_DOWN) * tick
        if stop_price <= 0 or take_price <= 0:
            raise BinanceDemoExecutionError("Calculated protection trigger price is invalid")

        stop_id = client_order_id_prefix + "_sl"
        take_id = client_order_id_prefix + "_tp"
        open_orders = await self.open_algo_orders(symbol)
        by_client_id = {str(o.get("clientAlgoId")): o for o in open_orders}
        existing_stop = by_client_id.get(stop_id)
        existing_take = by_client_id.get(take_id)
        if ((existing_stop and existing_stop.get("algoStatus") != "NEW")
                or (existing_take and existing_take.get("algoStatus") != "NEW")):
            raise BinanceDemoExecutionError("An existing protective order is not active; manual reconciliation is required")
        if existing_stop and existing_take:
            return {"verified": True, "stop_loss": existing_stop, "take_profit": existing_take}

        created: list[str] = []
        try:
            if not existing_stop:
                stop_result = await self._request("POST", "/fapi/v1/algoOrder", {
                    "algoType": "CONDITIONAL", "symbol": symbol.upper(), "side": side,
                    "type": "STOP_MARKET", "triggerPrice": format(stop_price, "f"),
                    "workingType": "MARK_PRICE", "closePosition": "true",
                    "priceProtect": "true", "clientAlgoId": stop_id,
                    "newOrderRespType": "RESULT",
                }, signed=True)
                if not isinstance(stop_result, dict) or stop_result.get("algoStatus") != "NEW":
                    raise BinanceDemoExecutionError("Stop-loss algo order was not confirmed active")
                created.append(stop_id)
                existing_stop = stop_result
            if not existing_take:
                take_result = await self._request("POST", "/fapi/v1/algoOrder", {
                    "algoType": "CONDITIONAL", "symbol": symbol.upper(), "side": side,
                    "type": "TAKE_PROFIT_MARKET", "triggerPrice": format(take_price, "f"),
                    "workingType": "MARK_PRICE", "closePosition": "true",
                    "priceProtect": "true", "clientAlgoId": take_id,
                    "newOrderRespType": "RESULT",
                }, signed=True)
                if not isinstance(take_result, dict) or take_result.get("algoStatus") != "NEW":
                    raise BinanceDemoExecutionError("Take-profit algo order was not confirmed active")
                created.append(take_id)
                existing_take = take_result
        except Exception as exc:
            cleanup_ok = True
            for client_id in reversed(created):
                try:
                    await self._cancel_algo_order(symbol, client_id)
                except Exception:
                    cleanup_ok = False
            if not cleanup_ok:
                raise BinanceDemoExecutionError(
                    "Protection pair is incomplete and cleanup failed; manual intervention required"
                ) from exc
            raise BinanceDemoExecutionError(
                "Protection pair was not fully installed; any newly created leg was cancelled"
            ) from exc

        return {"verified": True, "stop_loss": existing_stop, "take_profit": existing_take}



    async def cancel_v2_open_orders(self, *, symbols: tuple[str, ...],
                                   stop_loss_pct: Decimal = Decimal("0.01"),
                                   take_profit_pct: Decimal = Decimal("0.02")) -> dict[str, Any]:
        """Cancel only this platform's v2_ entry orders; never touch user, close or protection orders."""
        cancelled: list[str] = []
        resolved_filled: list[str] = []
        for symbol in symbols:
            open_orders = await self._request(
                "GET", "/fapi/v1/openOrders", {"symbol": symbol.upper()}, signed=True,
            )
            for order in open_orders:
                client_id = str(order.get("clientOrderId", ""))
                if not re.fullmatch(r"v2_[0-9a-f]{32}", client_id):
                    continue
                try:
                    result = await self._request("DELETE", "/fapi/v1/order", {
                        "symbol": symbol.upper(), "origClientOrderId": client_id,
                    }, signed=True)
                    if result.get("status") == "CANCELED":
                        cancelled.append(client_id)
                    elif result.get("status") == "FILLED":
                        resolved_filled.append(client_id)
                    else:
                        raise BinanceDemoExecutionError("Could not confirm V2 entry cancellation")
                except Exception as cancel_error:
                    current = await self._request("GET", "/fapi/v1/order", {
                        "symbol": symbol.upper(), "origClientOrderId": client_id,
                    }, signed=True)
                    status = str(current.get("status", "")).upper()
                    if status in {"CANCELED", "REJECTED", "EXPIRED"}:
                        cancelled.append(client_id)
                    elif status == "FILLED":
                        resolved_filled.append(client_id)
                    else:
                        raise BinanceDemoExecutionError(
                            "V2 entry order cancellation remains unresolved; manual reconciliation required"
                        ) from cancel_error

        protection = await self.maintain_protection(
            stop_loss_pct=stop_loss_pct, take_profit_pct=take_profit_pct,
        )
        unresolved: list[str] = []
        for symbol in symbols:
            remaining = await self._request(
                "GET", "/fapi/v1/openOrders", {"symbol": symbol.upper()}, signed=True,
            )
            unresolved.extend(
                str(order.get("clientOrderId", "")) for order in remaining
                if re.fullmatch(r"v2_[0-9a-f]{32}", str(order.get("clientOrderId", "")))
            )
        if unresolved:
            raise BinanceDemoExecutionError(
                "V2 entry orders remain open after cancellation: " + ",".join(unresolved)
            )
        return {"cancelled_entry_ids": cancelled,
                "filled_during_revoke": resolved_filled,
                "protection_maintenance": protection, "verified": True}

    async def maintain_protection(self, *, stop_loss_pct: Decimal = Decimal("0.01"),
                                  take_profit_pct: Decimal = Decimal("0.02")) -> dict[str, Any]:
        """Repair missing protection pairs and cancel V2 protection orders for flat symbols."""
        account = await self.reconcile_account()
        positions = {
            str(p["symbol"]): p for p in account.get("positions", [])
            if Decimal(str(p.get("positionAmt", "0"))) != 0
        }
        algo_orders = account.get("openAlgoOrders", [])
        outcomes: dict[str, Any] = {}
        by_symbol: dict[str, list[dict[str, Any]]] = {}
        for order in algo_orders:
            symbol = str(order.get("symbol", "")).upper()
            if str(order.get("clientAlgoId", "")).startswith("v2p_"):
                by_symbol.setdefault(symbol, []).append(order)

        for symbol, orders in by_symbol.items():
            if symbol not in positions:
                for order in orders:
                    client_id = str(order.get("clientAlgoId", ""))
                    await self._cancel_algo_order(symbol, client_id)
                outcomes[symbol] = {"status": "orphan_protection_cancelled"}
        for symbol, position in positions.items():
            orders = by_symbol.get(symbol, [])
            if any(not str(order.get("clientAlgoId", "")).endswith(("_sl", "_tp"))
                   for order in orders):
                outcomes[symbol] = {"status": "manual_reconciliation_required",
                                    "reason": "Unrecognized V2 protection order identifier"}
                continue
            prefixes = {
                str(order.get("clientAlgoId", ""))[:-3]
                for order in orders
                if str(order.get("clientAlgoId", "")).endswith(("_sl", "_tp"))
            }
            if len(prefixes) > 1:
                outcomes[symbol] = {"status": "manual_reconciliation_required",
                                    "reason": "Multiple V2 protection pairs are open"}
                continue
            if prefixes:
                prefix = next(iter(prefixes))
            else:
                seed = f"{symbol}|{position.get('positionAmt')}|{position.get('entryPrice')}"
                prefix = "v2p_" + hashlib.sha256(seed.encode()).hexdigest()[:20]
            try:
                result = await self.protect_position(
                    symbol=symbol, stop_loss_pct=stop_loss_pct,
                    take_profit_pct=take_profit_pct,
                    client_order_id_prefix=prefix,
                )
                outcomes[symbol] = {"status": "protected", "verified": result["verified"]}
            except Exception as exc:
                outcomes[symbol] = {"status": "protection_error",
                                    "error_type": type(exc).__name__}
        return outcomes

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None
