"""Exchange-side protective order lifecycle tests for Futures Demo."""

from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from src.config import settings
from src.services.binance_futures_client import binance_futures_client
from src.services.futures_order_executor import FuturesOrderExecutor


@pytest.fixture
def demo_settings(monkeypatch):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)


@pytest.fixture
def exchange_filters(monkeypatch):
    monkeypatch.setattr(
        binance_futures_client,
        "get_exchange_info",
        AsyncMock(return_value={
            "symbols": [{
                "symbol": "BTCUSDT",
                "contractType": "PERPETUAL",
                "quoteAsset": "USDT",
                "marginAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                ],
            }],
        }),
    )


@pytest.mark.asyncio
async def test_long_protective_triggers_are_directionally_rounded(
    demo_settings, exchange_filters, monkeypatch
):
    create = AsyncMock(side_effect=[
        {"orderId": 101, "status": "NEW"},
        {"orderId": 102, "status": "NEW"},
    ])
    monkeypatch.setattr(binance_futures_client, "create_protective_stop", create)
    executor = FuturesOrderExecutor()

    result = await executor.place_protective_orders(
        "BTCUSDT", "LONG", Decimal("49000.04"), Decimal("52000.04"), Decimal("0.01")
    )

    assert result == {"stop_loss_order_id": "101", "take_profit_order_id": "102"}
    assert create.await_args_list[0].kwargs["stop_price"] == Decimal("49000.0")
    assert create.await_args_list[1].kwargs["stop_price"] == Decimal("52000.1")
    assert create.await_args_list[0].kwargs["side"] == "SELL"


@pytest.mark.asyncio
async def test_short_protective_triggers_are_directionally_rounded(
    demo_settings, exchange_filters, monkeypatch
):
    create = AsyncMock(side_effect=[
        {"orderId": 201, "status": "NEW"},
        {"orderId": 202, "status": "NEW"},
    ])
    monkeypatch.setattr(binance_futures_client, "create_protective_stop", create)
    executor = FuturesOrderExecutor()

    await executor.place_protective_orders(
        "BTCUSDT", "SHORT", Decimal("51000.04"), Decimal("48000.04"), Decimal("0.01")
    )

    assert create.await_args_list[0].kwargs["stop_price"] == Decimal("51000.1")
    assert create.await_args_list[1].kwargs["stop_price"] == Decimal("48000.0")
    assert create.await_args_list[0].kwargs["side"] == "BUY"


@pytest.mark.asyncio
async def test_take_profit_failure_cancels_stop_and_attempts_emergency_close(
    demo_settings, exchange_filters, monkeypatch
):
    create_protective = AsyncMock(side_effect=[
        {"orderId": 301, "status": "NEW"},
        RuntimeError("exchange rejected take profit"),
    ])
    cancel = AsyncMock(return_value={"status": "CANCELED"})
    emergency = AsyncMock(return_value={"orderId": 401, "status": "FILLED"})
    monkeypatch.setattr(binance_futures_client, "create_protective_stop", create_protective)
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)
    monkeypatch.setattr(binance_futures_client, "get_order", AsyncMock(side_effect=RuntimeError("not found")))
    monkeypatch.setattr(binance_futures_client, "create_order", emergency)
    executor = FuturesOrderExecutor()

    with pytest.raises(RuntimeError, match="emergency close was attempted"):
        await executor.place_protective_orders(
            "BTCUSDT", "LONG", Decimal("49000"), Decimal("52000"), Decimal("0.01")
        )

    cancel.assert_awaited_once_with("BTCUSDT", 301)
    emergency.assert_awaited_once()
    assert emergency.await_args.kwargs["reduce_only"] is True
    assert emergency.await_args.kwargs["side"] == "SELL"
    assert emergency.await_args.kwargs["quantity"] == Decimal("0.01")


@pytest.mark.asyncio
async def test_protective_cleanup_attempts_both_orders(demo_settings, monkeypatch):
    cancel = AsyncMock(return_value={"status": "CANCELED"})
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)
    await FuturesOrderExecutor().cancel_protective_orders("BTCUSDT", ["501", "502"])
    assert cancel.await_count == 2


@pytest.mark.asyncio
async def test_ambiguous_stop_submission_is_looked_up_and_cancelled(
    demo_settings, exchange_filters, monkeypatch
):
    create_protective = AsyncMock(side_effect=TimeoutError("response lost"))
    lookup = AsyncMock(return_value={"orderId": 601, "status": "NEW"})
    cancel = AsyncMock(return_value={"status": "CANCELED"})
    emergency = AsyncMock(return_value={"orderId": 602, "status": "FILLED"})
    monkeypatch.setattr(binance_futures_client, "create_protective_stop", create_protective)
    monkeypatch.setattr(binance_futures_client, "get_order", lookup)
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)
    monkeypatch.setattr(binance_futures_client, "create_order", emergency)

    with pytest.raises(RuntimeError, match="emergency close was attempted"):
        await FuturesOrderExecutor().place_protective_orders(
            "BTCUSDT", "LONG", Decimal("49000"), Decimal("52000"), Decimal("0.01")
        )

    assert lookup.await_count == 2
    cancel.assert_awaited_once_with("BTCUSDT", 601)
    emergency.assert_awaited_once()


@pytest.mark.asyncio
async def test_cleanup_verifies_order_remains_open_after_cancel_error(
    demo_settings, monkeypatch
):
    cancel = AsyncMock(side_effect=RuntimeError("cancel timeout"))
    lookup = AsyncMock(return_value=[{"orderId": 701, "status": "NEW"}])
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)
    monkeypatch.setattr(binance_futures_client, "get_open_orders", lookup)

    confirmed = await FuturesOrderExecutor().cancel_protective_orders("BTCUSDT", [701])

    assert confirmed is False
    cancel.assert_awaited_once_with("BTCUSDT", 701)
    lookup.assert_awaited_once_with("BTCUSDT")


@pytest.mark.asyncio
async def test_filled_stop_cancels_take_profit_sibling(demo_settings, monkeypatch):
    lookup = AsyncMock(side_effect=[
        {"status": "FILLED", "orderId": 801},
        {"status": "NEW", "orderId": 802},
    ])
    cancel = AsyncMock(return_value={"status": "CANCELED"})
    monkeypatch.setattr(binance_futures_client, "get_order", lookup)
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)

    filled = await FuturesOrderExecutor().reconcile_protective_order_pair(
        "BTCUSDT", 801, 802
    )

    assert filled is True
    assert lookup.await_count == 2
    cancel.assert_awaited_once_with("BTCUSDT", 802)


@pytest.mark.asyncio
async def test_filled_take_profit_cancels_stop_loss_sibling(demo_settings, monkeypatch):
    lookup = AsyncMock(side_effect=[
        {"status": "NEW", "orderId": 811},
        {"status": "FILLED", "orderId": 812},
    ])
    cancel = AsyncMock(return_value={"status": "CANCELED"})
    monkeypatch.setattr(binance_futures_client, "get_order", lookup)
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)

    filled = await FuturesOrderExecutor().reconcile_protective_order_pair(
        "BTCUSDT", 811, 812
    )

    assert filled is True
    cancel.assert_awaited_once_with("BTCUSDT", 811)


@pytest.mark.asyncio
async def test_no_filled_trigger_does_not_cancel_either_order(demo_settings, monkeypatch):
    lookup = AsyncMock(side_effect=[
        {"status": "NEW", "orderId": 821},
        {"status": "NEW", "orderId": 822},
    ])
    cancel = AsyncMock()
    monkeypatch.setattr(binance_futures_client, "get_order", lookup)
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)

    filled = await FuturesOrderExecutor().reconcile_protective_order_pair(
        "BTCUSDT", 821, 822
    )

    assert filled is False
    cancel.assert_not_awaited()


@pytest.mark.asyncio
async def test_protective_status_lookup_failure_fails_closed(demo_settings, monkeypatch):
    lookup = AsyncMock(side_effect=RuntimeError("temporary API failure"))
    monkeypatch.setattr(binance_futures_client, "get_order", lookup)

    with pytest.raises(RuntimeError, match="status is unknown"):
        await FuturesOrderExecutor().reconcile_protective_order_pair(
            "BTCUSDT", 901, 902
        )


@pytest.mark.asyncio
async def test_filled_trigger_requires_confirmed_sibling_cancellation(demo_settings, monkeypatch):
    lookup = AsyncMock(side_effect=[
        {"status": "FILLED", "orderId": 911},
        {"status": "NEW", "orderId": 912},
    ])
    cancel = AsyncMock(side_effect=RuntimeError("cancel timeout"))
    open_orders = AsyncMock(return_value=[{"orderId": 912, "status": "NEW"}])
    monkeypatch.setattr(binance_futures_client, "get_order", lookup)
    monkeypatch.setattr(binance_futures_client, "cancel_order", cancel)
    monkeypatch.setattr(binance_futures_client, "get_open_orders", open_orders)

    with pytest.raises(RuntimeError, match="cancellation is unconfirmed"):
        await FuturesOrderExecutor().reconcile_protective_order_pair(
            "BTCUSDT", 911, 912
        )

    cancel.assert_awaited_once_with("BTCUSDT", 912)
    open_orders.assert_awaited_once_with("BTCUSDT")
