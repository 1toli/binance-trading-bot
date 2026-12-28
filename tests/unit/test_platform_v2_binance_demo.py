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
