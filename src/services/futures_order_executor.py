"""安全的 Binance USDⓈ-M Futures 订单执行器。"""

from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP
from typing import Dict, Optional
from uuid import uuid4

from src.config import settings
from src.logger import logger
from src.services.binance_futures_client import binance_futures_client
from src.services.risk_manager import Order, risk_management_system
from src.services.runtime_settings import runtime_settings
from src.services.order_executor import ExecutionResult


class FuturesOrderExecutor:
    """USDⓈ-M Futures 执行器；只允许 Demo 下单，实盘保持锁定。"""

    def __init__(self) -> None:
        self._symbol_filters: Dict[str, Dict] = {}

    def _failure(self, message: str) -> list:
        return [ExecutionResult(
            success=False,
            order_id=None,
            executed_price=None,
            executed_quantity=Decimal("0"),
            total_cost=Decimal("0"),
            commission=Decimal("0"),
            timestamp=datetime.utcnow(),
            error_message=message,
        )]

    async def _get_filters(self, symbol: str) -> Dict:
        symbol = symbol.upper()
        if symbol not in self._symbol_filters:
            info = await binance_futures_client.get_exchange_info()
            item = next(
                (x for x in info.get("symbols", []) if x.get("symbol") == symbol),
                None,
            )
            if not item:
                raise ValueError(f"Unknown USDⓈ-M Futures symbol: {symbol}")
            if (
                item.get("contractType") != "PERPETUAL"
                or item.get("quoteAsset") != "USDT"
                or item.get("marginAsset") != "USDT"
            ):
                raise ValueError(f"{symbol} is not a USDT-margined perpetual contract")
            self._symbol_filters[symbol] = {
                f.get("filterType"): f for f in item.get("filters", [])
            }
        return self._symbol_filters[symbol]

    async def place_protective_orders(
        self,
        symbol: str,
        position_side: str,
        stop_loss: Decimal,
        take_profit: Decimal,
        quantity: Decimal,
    ) -> Dict[str, str]:
        """Place and verify both exchange-side close-all triggers on Demo.

        If either trigger cannot be confirmed, cancel any sibling trigger and
        immediately attempt a reduce-only market close. A caller must not
        treat the position as protected unless this method returns both IDs.
        """
        if settings.DRY_RUN or not settings.BINANCE_TESTNET:
            raise RuntimeError("Exchange-side protective orders require non-dry-run Futures Demo.")
        if position_side not in {"LONG", "SHORT"}:
            raise ValueError("position_side must be LONG or SHORT")
        quantity = Decimal(str(quantity))
        if not quantity.is_finite() or quantity <= 0:
            raise ValueError("Protective order quantity must be a positive decimal")

        filters = await self._get_filters(symbol)
        price_filter = filters.get("PRICE_FILTER") or {}
        tick = Decimal(str(price_filter.get("tickSize") or "0"))
        if tick <= 0:
            raise ValueError(f"Missing valid price tick size for {symbol}")

        def normalize_trigger(value: Decimal, rounding) -> Decimal:
            price = Decimal(str(value))
            if not price.is_finite() or price <= 0:
                raise ValueError("Protective trigger prices must be positive decimals")
            return (price / tick).to_integral_value(rounding=rounding) * tick

        # Keep triggers on the protective side of the requested level.
        if position_side == "LONG":
            stop = normalize_trigger(stop_loss, ROUND_DOWN)
            target = normalize_trigger(take_profit, ROUND_UP)
            exit_side = "SELL"
        else:
            stop = normalize_trigger(stop_loss, ROUND_UP)
            target = normalize_trigger(take_profit, ROUND_DOWN)
            exit_side = "BUY"

        min_price = Decimal(str(price_filter.get("minPrice") or "0"))
        max_price = Decimal(str(price_filter.get("maxPrice") or "0"))
        for trigger in (stop, target):
            if trigger <= 0 or trigger < min_price or (max_price > 0 and trigger > max_price):
                raise ValueError(f"Protective trigger {trigger} is outside the exchange price filter")
        if stop == target:
            raise ValueError("Invalid normalized protective trigger prices")

        placed: Dict[str, str] = {}
        # Stable IDs allow lookup when an exchange accepted an order but its response was lost.
        client_ids = {
            "stop_loss": f"psl_{uuid4().hex[:20]}",
            "take_profit": f"ptp_{uuid4().hex[:20]}",
        }
        try:
            stop_response = await binance_futures_client.create_protective_stop(
                symbol=symbol,
                side=exit_side,
                stop_price=stop,
                order_type="STOP_MARKET",
                working_type="MARK_PRICE",
                client_order_id=client_ids["stop_loss"],
            )
            stop_id = stop_response.get("orderId")
            if stop_id is None or stop_response.get("status") not in {"NEW", "ACCEPTED"}:
                raise RuntimeError("Exchange did not confirm the stop-loss trigger")
            placed["stop_loss_order_id"] = str(stop_id)

            target_response = await binance_futures_client.create_protective_stop(
                symbol=symbol,
                side=exit_side,
                stop_price=target,
                order_type="TAKE_PROFIT_MARKET",
                working_type="MARK_PRICE",
                client_order_id=client_ids["take_profit"],
            )
            target_id = target_response.get("orderId")
            if target_id is None or target_response.get("status") not in {"NEW", "ACCEPTED"}:
                raise RuntimeError("Exchange did not confirm the take-profit trigger")
            placed["take_profit_order_id"] = str(target_id)
            return placed
        except Exception as exc:
            # A timeout does not prove Binance rejected the order. Resolve both
            # client IDs before cleanup to avoid leaving an orphan trigger.
            known_ids = {int(value) for value in placed.values()}
            for role, client_id in client_ids.items():
                try:
                    remote = await binance_futures_client.get_order(
                        symbol, orig_client_order_id=client_id
                    )
                    remote_id = remote.get("orderId")
                    if remote_id is not None and remote.get("status") in {"NEW", "ACCEPTED"}:
                        known_ids.add(int(remote_id))
                except Exception:
                    logger.critical(
                        "Could not resolve protective order outcome for %s (%s); reconciliation required",
                        symbol, role,
                    )
            for order_id in known_ids:
                try:
                    await binance_futures_client.cancel_order(symbol, order_id)
                except Exception as cancel_exc:
                    try:
                        open_orders = await binance_futures_client.get_open_orders(symbol)
                        still_open = any(int(item.get("orderId", -1)) == order_id for item in open_orders)
                    except Exception:
                        still_open = True
                    if still_open:
                        logger.critical(
                            "Protective trigger %s may remain open for %s after setup failure: %s",
                            order_id, symbol, cancel_exc,
                        )
            # Emergency reduce-only close is attempted even when cancellation
            # fails; a closePosition trigger is never assumed to be gone.
            try:
                await binance_futures_client.create_order(
                    symbol=symbol,
                    side="SELL" if position_side == "LONG" else "BUY",
                    order_type="MARKET",
                    quantity=Decimal(str(quantity)),
                    reduce_only=True,
                )
            except Exception as close_exc:
                logger.critical(
                    "CRITICAL: protective setup and emergency close failed for %s: %s",
                    symbol, close_exc,
                )
            raise RuntimeError(
                f"Protective order setup failed for {symbol}; emergency close was attempted: {exc}"
            ) from exc

    async def reconcile_protective_order_pair(
        self, symbol: str, stop_loss_order_id, take_profit_order_id
    ) -> bool:
        """Detect a filled trigger and cancel its sibling; return whether one filled."""
        ids = {
            "stop_loss": stop_loss_order_id,
            "take_profit": take_profit_order_id,
        }
        states = {}
        for role, order_id in ids.items():
            if order_id is None:
                continue
            try:
                order = await binance_futures_client.get_order(
                    symbol, order_id=int(order_id)
                )
                states[role] = str(order.get("status") or "").upper()
            except Exception as exc:
                # An unavailable status must never be interpreted as a fill.
                logger.warning(
                    "Could not reconcile protective order %s for %s: %s",
                    order_id, symbol, exc,
                )
        missing_roles = [role for role, order_id in ids.items() if order_id is not None and role not in states]
        if missing_roles:
            raise RuntimeError(
                f"Protective order status is unknown for {symbol}: {', '.join(missing_roles)}"
            )

        filled_roles = [role for role, status in states.items() if status == "FILLED"]
        if not filled_roles:
            return False

        # Once one close-all trigger fills, cancel the other immediately.
        sibling_ids = [
            order_id for role, order_id in ids.items()
            if order_id is not None and role not in filled_roles
        ]
        if not await self.cancel_protective_orders(symbol, sibling_ids):
            raise RuntimeError(
                f"Protective sibling cancellation is unconfirmed for {symbol}; "
                "manual reconciliation is required."
            )
        logger.warning(
            "Protective trigger filled for %s (%s); sibling cancellation requested",
            symbol, ", ".join(filled_roles),
        )
        return True

    async def cancel_protective_orders(self, symbol: str, order_ids) -> bool:
        """Cancel sibling triggers; return False unless every cancellation is confirmed."""
        unresolved = []
        for order_id in order_ids:
            if order_id is None:
                continue
            try:
                await binance_futures_client.cancel_order(symbol, int(order_id))
                continue
            except Exception as exc:
                try:
                    open_orders = await binance_futures_client.get_open_orders(symbol)
                    still_open = any(
                        int(item.get("orderId", -1)) == int(order_id)
                        for item in open_orders
                    )
                except Exception as lookup_exc:
                    unresolved.append(f"{order_id}: cancel={exc}; lookup={lookup_exc}")
                    continue
                if still_open:
                    unresolved.append(f"{order_id}: still open after cancel error: {exc}")
        if unresolved:
            logger.critical(
                "Protective sibling cancellation is unconfirmed for %s: %s",
                symbol, "; ".join(unresolved),
            )
            return False
        return True

    async def execute_order(self, order: Order) -> list:
        """风险验证、数量精度校验后，向 Futures Demo 提交订单。"""
        try:
            if settings.DRY_RUN:
                return self._failure("DRY_RUN is enabled; exchange order submission is blocked.")
            if not settings.BINANCE_TESTNET:
                if not runtime_settings.live_ai_authorized:
                    return self._failure("Live AI authorization is off; live order submission is blocked.")
                return self._failure(
                    "Live AI authorization is recorded, but live execution remains locked "
                    "until isolated live credentials and mandatory live risk safeguards are implemented."
                )

            mode = await binance_futures_client.get_position_mode()
            if mode.get("dualSidePosition"):
                return self._failure(
                    "Hedge Mode is not supported yet; switch the Futures account to One-way Mode."
                )

            ticker = await binance_futures_client.get_ticker_price(order.symbol)
            if isinstance(ticker, list):
                ticker = next((x for x in ticker if x.get("symbol") == order.symbol), None)
            if not isinstance(ticker, dict) or not ticker.get("price"):
                return self._failure(f"Unable to obtain Futures price for {order.symbol}")
            market_price = Decimal(str(ticker["price"]))

            # Market orders must be risk-checked against a live Futures price,
            # never against a missing or client-supplied placeholder price.
            if order.order_type.upper() == "MARKET" or order.price is None:
                order.price = market_price

            filters = await self._get_filters(order.symbol)
            order_type = order.order_type.upper()
            lot = (
                filters.get("MARKET_LOT_SIZE") if order_type == "MARKET"
                else filters.get("LOT_SIZE")
            ) or filters.get("LOT_SIZE") or filters.get("MARKET_LOT_SIZE")
            if not lot:
                return self._failure(f"Missing quantity filters for {order.symbol}")

            step = Decimal(str(lot.get("stepSize") or "0"))
            min_qty = Decimal(str(lot.get("minQty") or "0"))
            quantity = Decimal(str(order.quantity))
            if step <= 0 or quantity <= 0:
                return self._failure("Invalid order quantity or exchange step size.")
            quantity = (quantity / step).to_integral_value(rounding=ROUND_DOWN) * step
            if quantity < min_qty or quantity <= 0:
                return self._failure(f"Quantity is below the Futures minimum for {order.symbol}.")
            order.quantity = quantity

            effective_price = market_price
            if order_type == "LIMIT":
                price_filter = filters.get("PRICE_FILTER") or {}
                tick_size = Decimal(str(price_filter.get("tickSize") or "0"))
                if tick_size <= 0:
                    return self._failure(f"Missing price tick size for {order.symbol}")
                requested_price = Decimal(str(order.price))
                if requested_price <= 0:
                    return self._failure("Limit price must be positive.")
                effective_price = (
                    (requested_price / tick_size).to_integral_value(rounding=ROUND_DOWN)
                    * tick_size
                )
                min_price = Decimal(str(price_filter.get("minPrice") or "0"))
                max_price = Decimal(str(price_filter.get("maxPrice") or "0"))
                if effective_price < min_price or (max_price > 0 and effective_price > max_price):
                    return self._failure(f"Limit price is outside the Futures price filter for {order.symbol}.")
                order.price = effective_price

            notional_filter = filters.get("MIN_NOTIONAL") or filters.get("NOTIONAL") or {}
            min_notional = Decimal(str(
                notional_filter.get("notional")
                or notional_filter.get("minNotional")
                or "0"
            ))
            order_notional = quantity * effective_price
            if order_notional < min_notional:
                return self._failure(
                    f"Order notional {order_notional} is below exchange minimum {min_notional}."
                )

            # Validate the exact rounded quantity/price that will be submitted.
            validation = await risk_management_system.validate_order(order)
            if not validation.is_valid:
                return self._failure(f"Risk rejected order: {validation.reason}")

            # The final gate and exchange submission share a lock with the
            # runtime kill switch. Revocation waits for an in-flight submission,
            # and no later entry can pass this gate. Reduce-only exits remain allowed.
            async with runtime_settings.entry_execution_lock:
                if not order.reduce_only and (runtime_settings.dry_run or settings.DRY_RUN):
                    return self._failure("Dry-run mode was enabled before order submission.")
                if not order.reduce_only and not runtime_settings.trading_enabled:
                    return self._failure("Trading authorization was revoked before order submission.")
                if not order.reduce_only and not settings.BINANCE_TESTNET and not runtime_settings.live_ai_authorized:
                    return self._failure("Live AI authorization was revoked before order submission.")
                response = await binance_futures_client.create_order(
                    symbol=order.symbol,
                    side=order.side,
                    order_type=order.order_type,
                    quantity=quantity,
                    price=order.price,
                    reduce_only=order.reduce_only,
                )
            executed_qty = Decimal(str(response.get("executedQty") or "0"))
            executed_price = Decimal(str(response.get("avgPrice") or "0"))
            if executed_price <= 0:
                executed_price = market_price
            quote = Decimal(str(response.get("cumQuote") or (executed_qty * executed_price)))
            status = str(response.get("status") or "")
            success = executed_qty > 0 and (status == "FILLED" or (status == "PARTIALLY_FILLED" and not order.reduce_only))
            return [ExecutionResult(
                success=success,
                order_id=str(response.get("orderId")) if response.get("orderId") is not None else None,
                executed_price=executed_price if executed_qty > 0 else None,
                executed_quantity=executed_qty,
                total_cost=quote,
                commission=Decimal("0"),
                timestamp=datetime.utcnow(),
                error_message=None if success else f"Futures order status: {status or 'unknown'}",
            )]
        except (InvalidOperation, ValueError) as e:
            logger.warning(f"Futures order validation failed: {e}")
            return self._failure(str(e))
        except Exception as e:
            logger.error(f"Futures order execution failed: {e}", exc_info=True)
            return self._failure(str(e))


futures_order_executor = FuturesOrderExecutor()
