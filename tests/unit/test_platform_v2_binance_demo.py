from decimal import Decimal
import pytest

from src.platform_v2.binance_demo_execution import BinanceFuturesDemoExecution

@pytest.mark.asyncio
async def test_demo_quantity_rounds_down_to_market_step():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def filters(symbol):
        return {"step_size": Decimal("0.1"), "min_qty": Decimal("0.1"),
                "min_notional": Decimal("5")}
    adapter._symbol_filters = filters
    qty = await adapter._quantity("BTCUSDT", "105", "10")
    assert qty == Decimal("10.5")

@pytest.mark.asyncio
async def test_demo_entry_uses_idempotent_client_order_id():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    calls = []
    async def existing(symbol, client_order_id): return None
    async def quantity(symbol, notional, reference_price): return Decimal("0.01")
    async def request(method, path, params=None, signed=False):
        calls.append((method, path, params, signed))
        return {"status": "NEW", "clientOrderId": params["newClientOrderId"]}
    adapter._existing_order = existing
    adapter._quantity = quantity
    adapter._request = request
    result = await adapter.submit_entry(symbol="BTCUSDT", side="BUY", notional="100",
                                        reference_price="10000", client_order_id="v2_order_1")
    assert result["status"] == "NEW"
    assert calls[0][0:2] == ("POST", "/fapi/v1/order")
    assert calls[0][2]["newClientOrderId"] == "v2_order_1"

@pytest.mark.asyncio
async def test_demo_close_is_reduce_only_and_uses_position_side():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def existing(symbol, client_order_id): return None
    async def filters(symbol):
        return {"step_size": Decimal("0.001"), "min_qty": Decimal("0.001"),
                "min_notional": Decimal("5")}
    async def reconcile(symbol=None):
        return {"dualSidePosition": False, "positions": [{"symbol": "BTCUSDT", "positionAmt": "-0.02"}]}
    calls = []
    async def request(method, path, params=None, signed=False):
        calls.append(params)
        return {"status": "NEW"}
    adapter._existing_order = existing
    adapter._symbol_filters = filters
    adapter.reconcile_account = reconcile
    adapter._request = request
    await adapter.close_position(symbol="BTCUSDT", quantity="0.01",
                                 reference_price="10000", client_order_id="v2_close_1")
    assert calls[0]["side"] == "BUY"
    assert calls[0]["reduceOnly"] == "true"
    assert calls[0]["quantity"] == "0.01"



def test_demo_adapter_uses_only_current_demo_rest_host():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    assert adapter.BASE_URL == "https://demo-fapi.binance.com"



@pytest.mark.asyncio
async def test_demo_protection_places_verified_close_all_stop_and_take_profit():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {"dualSidePosition": False, "positions": [{
            "symbol": "BTCUSDT", "positionAmt": "0.01", "entryPrice": "100",
        }]}
    async def filters(symbol):
        return {"step_size": Decimal("0.001"), "min_qty": Decimal("0.001"),
                "min_notional": Decimal("5"), "tick_size": Decimal("0.1")}
    async def open_orders(symbol):
        return []
    calls = []
    async def request(method, path, params=None, signed=False):
        calls.append((method, path, params, signed))
        return {"algoStatus": "NEW", "clientAlgoId": params["clientAlgoId"]}
    adapter.reconcile_account = reconcile
    adapter._symbol_filters = filters
    adapter.open_algo_orders = open_orders
    adapter._request = request
    result = await adapter.protect_position(
        symbol="BTCUSDT", stop_loss_pct=Decimal("0.01"),
        take_profit_pct=Decimal("0.02"), client_order_id_prefix="v2p_abc123",
    )
    assert result["verified"] is True
    assert len(calls) == 2
    assert calls[0][1] == "/fapi/v1/algoOrder"
    assert calls[0][2]["type"] == "STOP_MARKET"
    assert calls[0][2]["side"] == "SELL"
    assert calls[0][2]["closePosition"] == "true"
    assert "quantity" not in calls[0][2]
    assert calls[1][2]["type"] == "TAKE_PROFIT_MARKET"
    assert calls[1][2]["triggerPrice"] == "102.0"


@pytest.mark.asyncio
async def test_demo_protection_cancels_stop_if_take_profit_leg_fails():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {"dualSidePosition": False, "positions": [{
            "symbol": "BTCUSDT", "positionAmt": "-0.01", "entryPrice": "100",
        }]}
    async def filters(symbol):
        return {"step_size": Decimal("0.001"), "min_qty": Decimal("0.001"),
                "min_notional": Decimal("5"), "tick_size": Decimal("0.1")}
    async def open_orders(symbol):
        return []
    calls, cancelled = [], []
    async def request(method, path, params=None, signed=False):
        calls.append((method, path, params))
        if method == "POST" and params["type"] == "TAKE_PROFIT_MARKET":
            raise RuntimeError("simulated second-leg failure")
        return {"algoStatus": "NEW", "clientAlgoId": params["clientAlgoId"]}
    async def cancel(symbol, client_algo_id):
        cancelled.append(client_algo_id)
        return {"complete": True}
    adapter.reconcile_account = reconcile
    adapter._symbol_filters = filters
    adapter.open_algo_orders = open_orders
    adapter._request = request
    adapter._cancel_algo_order = cancel
    with pytest.raises(Exception, match="Protection pair was not fully installed"):
        await adapter.protect_position(
            symbol="BTCUSDT", stop_loss_pct=Decimal("0.01"),
            take_profit_pct=Decimal("0.02"), client_order_id_prefix="v2p_abc123",
        )
    assert cancelled == ["v2p_abc123_sl"]
    assert calls[0][2]["side"] == "BUY"
    assert calls[0][2]["triggerPrice"] == "101.0"



@pytest.mark.asyncio
async def test_demo_risk_context_blocks_existing_position_without_both_protections():
    from datetime import datetime, timezone
    from src.platform_v2.binance_demo_risk_context import BinanceDemoRiskContextProvider
    from src.platform_v2.contracts import Candle, MarketSnapshot

    now = datetime.now(timezone.utc)
    candle = Candle("BTCUSDT", "5m", now, now, Decimal("100"), Decimal("101"),
                    Decimal("99"), Decimal("100"), Decimal("1"), True)
    snapshot = MarketSnapshot("BTCUSDT", now, {"5m": (candle,)}, Decimal("100"), "test")

    class Execution:
        async def reconcile_account(self, symbol=None):
            return {
                "reconciled": True, "canTrade": True, "dualSidePosition": False,
                "multiAssetsMargin": False, "availableBalance": "1000",
                "dailyRealizedPnl": "0", "recentOrderCount": 0,
                "positions": [{"symbol": "BTCUSDT", "positionAmt": "0.01"}],
                "positionSettings": [{"symbol": "BTCUSDT", "leverage": "1", "marginType": "isolated"}],
                "openAlgoOrders": [],
            }

    provider = BinanceDemoRiskContextProvider(
        execution=Execution(), leverage=Decimal("1"),
        trading_enabled=True, user_authorized=True,
    )
    context = await provider.build(snapshot, "20")
    assert context.protection_verified is False



@pytest.mark.asyncio
async def test_demo_protection_maintenance_repairs_position_missing_protection():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {
            "dualSidePosition": False,
            "positions": [{"symbol": "BTCUSDT", "positionAmt": "0.01", "entryPrice": "100"}],
            "openAlgoOrders": [],
        }
    async def filters(symbol):
        return {"step_size": Decimal("0.001"), "min_qty": Decimal("0.001"),
                "min_notional": Decimal("5"), "tick_size": Decimal("0.1")}
    async def open_orders(symbol):
        return []
    async def request(method, path, params=None, signed=False):
        return {"algoStatus": "NEW", "clientAlgoId": params["clientAlgoId"]}
    adapter.reconcile_account = reconcile
    adapter._symbol_filters = filters
    adapter.open_algo_orders = open_orders
    adapter._request = request
    result = await adapter.maintain_protection()
    assert result["BTCUSDT"]["status"] == "protected"
    assert result["BTCUSDT"]["verified"] is True


@pytest.mark.asyncio
async def test_demo_protection_maintenance_cancels_orphan_orders_when_flat():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {
            "positions": [],
            "openAlgoOrders": [{"symbol": "BTCUSDT", "clientAlgoId": "v2p_old_sl"}],
        }
    cancelled = []
    async def cancel(symbol, client_algo_id):
        cancelled.append((symbol, client_algo_id))
        return {"complete": True}
    adapter.reconcile_account = reconcile
    adapter._cancel_algo_order = cancel
    result = await adapter.maintain_protection()
    assert result["BTCUSDT"]["status"] == "orphan_protection_cancelled"
    assert cancelled == [("BTCUSDT", "v2p_old_sl")]



@pytest.mark.asyncio
async def test_demo_prepare_symbol_sets_isolated_margin_and_leverage_when_flat():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    reads = 0
    async def reconcile(symbol=None):
        nonlocal reads
        reads += 1
        margin = "cross" if reads == 1 else "isolated"
        leverage = "2" if reads == 1 else "3"
        return {
            "dualSidePosition": False, "multiAssetsMargin": False,
            "positions": [], "openOrders": [], "openAlgoOrders": [],
            "positionSettings": [{"symbol": "BTCUSDT", "marginType": margin,
                                  "leverage": leverage}],
        }
    calls = []
    async def request(method, path, params=None, signed=False):
        calls.append((method, path, params))
        return {"symbol": "BTCUSDT"}
    adapter.reconcile_account = reconcile
    adapter._request = request
    result = await adapter.prepare_symbol(symbol="BTCUSDT", leverage=Decimal("3"))
    assert result["prepared"] is True
    assert [call[1] for call in calls] == ["/fapi/v1/marginType", "/fapi/v1/leverage"]


@pytest.mark.asyncio
async def test_demo_prepare_symbol_never_changes_settings_with_existing_exposure():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {
            "dualSidePosition": False, "multiAssetsMargin": False,
            "positions": [{"symbol": "BTCUSDT", "positionAmt": "0.01"}],
            "openOrders": [], "openAlgoOrders": [],
            "positionSettings": [{"symbol": "BTCUSDT", "marginType": "cross",
                                  "leverage": "2"}],
        }
    async def request(*args, **kwargs):
        raise AssertionError("Must not mutate settings while exposure exists")
    adapter.reconcile_account = reconcile
    adapter._request = request
    with pytest.raises(Exception, match="Existing exposure/orders"):
        await adapter.prepare_symbol(symbol="BTCUSDT", leverage=Decimal("3"))



@pytest.mark.asyncio
async def test_demo_stop_cancels_only_platform_entry_orders():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {"openOrders": [
            {"clientOrderId": "v2_" + "a" * 32, "symbol": "BTCUSDT"},
            {"clientOrderId": "manual_order", "symbol": "BTCUSDT"},
            {"clientOrderId": "v2c_close", "symbol": "BTCUSDT"},
        ]}
    cancelled = []
    async def request(method, path, params=None, signed=False):
        cancelled.append(params["origClientOrderId"])
        return {"status": "CANCELED"}
    adapter.reconcile_account = reconcile
    adapter._request = request
    result = await adapter.cancel_open_entries(symbol="BTCUSDT")
    assert result == ["v2_" + "a" * 32]
    assert cancelled == ["v2_" + "a" * 32]



@pytest.mark.asyncio
async def test_demo_protection_maintenance_fails_closed_on_malformed_v2_order_id():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {
            "dualSidePosition": False,
            "positions": [{"symbol": "BTCUSDT", "positionAmt": "0.01", "entryPrice": "100"}],
            "openAlgoOrders": [{"symbol": "BTCUSDT", "clientAlgoId": "v2p_unknown"}],
        }
    async def protect(**kwargs):
        raise AssertionError("Must not create a new pair around an unknown order")
    adapter.reconcile_account = reconcile
    adapter.protect_position = protect
    result = await adapter.maintain_protection()
    assert result["BTCUSDT"]["status"] == "manual_reconciliation_required"



@pytest.mark.asyncio
async def test_demo_protection_does_not_accept_stale_trigger_prices():
    adapter = BinanceFuturesDemoExecution(api_key="test-key", api_secret="test-secret")
    async def reconcile(symbol=None):
        return {"dualSidePosition": False, "positions": [{
            "symbol": "BTCUSDT", "positionAmt": "0.01", "entryPrice": "100",
        }]}
    async def filters(symbol):
        return {"step_size": Decimal("0.001"), "min_qty": Decimal("0.001"),
                "min_notional": Decimal("5"), "tick_size": Decimal("0.1")}
    async def open_orders(symbol):
        return [
            {"clientAlgoId": "v2p_existing_sl", "algoStatus": "NEW", "triggerPrice": "98.0"},
            {"clientAlgoId": "v2p_existing_tp", "algoStatus": "NEW", "triggerPrice": "102.0"},
        ]
    adapter.reconcile_account = reconcile
    adapter._symbol_filters = filters
    adapter.open_algo_orders = open_orders
    with pytest.raises(Exception, match="no longer match"):
        await adapter.protect_position(
            symbol="BTCUSDT", stop_loss_pct=Decimal("0.01"),
            take_profit_pct=Decimal("0.02"), client_order_id_prefix="v2p_existing",
        )
