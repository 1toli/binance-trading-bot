"""Tests for USDⓈ-M Futures order precision and safety gates."""

from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from src.config import settings
from src.services.futures_order_executor import FuturesOrderExecutor
from src.services.risk_manager import Order, ValidationResult, risk_management_system
from src.services.binance_futures_client import binance_futures_client
from src.services.runtime_settings import runtime_settings


@pytest.mark.asyncio
async def test_limit_order_is_rounded_to_exchange_filters(monkeypatch):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    monkeypatch.setattr(runtime_settings, "_trading_enabled", True)
    monkeypatch.setattr(runtime_settings, "_dry_run", False)
    monkeypatch.setattr(settings, "DRY_RUN", False)
    executor = FuturesOrderExecutor()
    monkeypatch.setattr(
        binance_futures_client,
        "get_position_mode",
        AsyncMock(return_value={"dualSidePosition": False}),
    )
    monkeypatch.setattr(
        binance_futures_client,
        "get_ticker_price",
        AsyncMock(return_value={"symbol": "BTCUSDT", "price": "50000"}),
    )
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
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "MARKET_LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "PRICE_FILTER", "tickSize": "0.1", "minPrice": "0.1", "maxPrice": "1000000"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5"},
                ],
            }],
        }),
    )
    create_order = AsyncMock(return_value={
        "orderId": 123,
        "executedQty": "0.001",
        "avgPrice": "49999.9",
        "cumQuote": "49.9999",
        "status": "FILLED",
    })
    monkeypatch.setattr(binance_futures_client, "create_order", create_order)
    monkeypatch.setattr(
        risk_management_system,
        "validate_order",
        AsyncMock(return_value=ValidationResult(is_valid=True)),
    )

    result = await executor.execute_order(Order(
        symbol="BTCUSDT",
        side="BUY",
        order_type="LIMIT",
        quantity=Decimal("0.0019"),
        price=Decimal("49999.99"),
    ))

    assert result[0].success is True
    create_order.assert_awaited_once()
    args = create_order.await_args.kwargs
    assert args["quantity"] == Decimal("0.001")
    assert args["price"] == Decimal("49999.9")


@pytest.mark.asyncio
async def test_dry_run_blocks_futures_executor_before_network(monkeypatch):
    monkeypatch.setattr(settings, "DRY_RUN", True)
    executor = FuturesOrderExecutor()
    mode = AsyncMock()
    monkeypatch.setattr(binance_futures_client, "get_position_mode", mode)

    result = await executor.execute_order(Order(
        symbol="BTCUSDT",
        side="BUY",
        quantity=Decimal("0.001"),
    ))

    assert result[0].success is False
    mode.assert_not_awaited()
