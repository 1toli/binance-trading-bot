"""Explicitly gated Binance Futures Demo risk context provider."""
from __future__ import annotations
from datetime import datetime, timezone
from decimal import Decimal
from .contracts import MarketSnapshot
from .binance_demo_execution import BinanceFuturesDemoExecution
from .risk import RiskContext

class BinanceDemoRiskContextProvider:
    def __init__(self, *, execution: BinanceFuturesDemoExecution,
                 leverage: Decimal, trading_enabled: bool,
                 user_authorized: bool):
        if not leverage.is_finite() or leverage < 1:
            raise ValueError("Leverage must be finite and at least one")
        self.execution = execution
        self.leverage = leverage
        self.trading_enabled = trading_enabled
        self.user_authorized = user_authorized

    async def build(self, snapshot: MarketSnapshot, proposed_notional: str) -> RiskContext:
        snapshot.validate()
        account = await self.execution.reconcile_account(symbol=snapshot.symbol)
        if (not account.get("reconciled") or not account.get("canTrade")
                or account.get("dualSidePosition", True)
                or account.get("multiAssetsMargin", True)):
            raise RuntimeError("Futures Demo account is unavailable or not tradable")
        symbol_settings = next((p for p in account["positionSettings"]
                                if p["symbol"] == snapshot.symbol), None)
        if symbol_settings is None:
            raise RuntimeError("Exchange did not return settings for this symbol")
        exchange_leverage = Decimal(symbol_settings["leverage"])
        if exchange_leverage != self.leverage:
            raise RuntimeError("Configured leverage does not match Binance Futures Demo leverage")
        if symbol_settings.get("marginType") != "isolated":
            raise RuntimeError("Only isolated margin is supported by this V2 risk context")
        current_notional = Decimal("0")
        symbol_position = None
        for position in account["positions"]:
            if position["symbol"] == snapshot.symbol:
                current_notional += abs(Decimal(position["positionAmt"])) * snapshot.mark_price
                symbol_position = position
        protection_verified = True
        if symbol_position is not None:
            active_protection = [
                order for order in account.get("openAlgoOrders", [])
                if str(order.get("clientAlgoId", "")).startswith("v2p_")
                and order.get("algoStatus") == "NEW"
            ]
            stop_prefixes = {
                str(order.get("clientAlgoId", ""))[:-3]
                for order in active_protection
                if order.get("orderType") == "STOP_MARKET"
                and str(order.get("clientAlgoId", "")).endswith("_sl")
                and str(order.get("closePosition", "")).lower() == "true"
            }
            take_prefixes = {
                str(order.get("clientAlgoId", ""))[:-3]
                for order in active_protection
                if order.get("orderType") == "TAKE_PROFIT_MARKET"
                and str(order.get("clientAlgoId", "")).endswith("_tp")
                and str(order.get("closePosition", "")).lower() == "true"
            }
            protection_verified = bool(stop_prefixes.intersection(take_prefixes))
        return RiskContext(
            now=datetime.now(timezone.utc),
            current_position_notional=current_notional,
            proposed_notional=Decimal(proposed_notional),
            daily_realized_pnl=Decimal(account["dailyRealizedPnl"]),
            leverage=self.leverage,
            open_order_count_last_minute=int(account["recentOrderCount"]),
            trading_enabled=self.trading_enabled,
            user_authorized=self.user_authorized,
            exchange_connected=True,
            account_reconciled=True,
            available_balance=Decimal(account["availableBalance"]),
            protection_verified=protection_verified,
            pending_orders=bool(account.get("openOrders")) or int(account.get("pendingOrderCount", 0)) > 0,
        )
