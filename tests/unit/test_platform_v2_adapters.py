from datetime import datetime, timedelta, timezone
from decimal import Decimal
import pytest

from src.platform_v2.contracts import Candle, MarketSnapshot, TradeAction
from src.platform_v2.strategy import MultiTimeframeTrendStrategy
from src.platform_v2.paper_execution import PaperExecutionAdapter

def _snapshot_for_strategy():
    now = datetime.now(timezone.utc)
    data = {}
    for interval in ("5m", "15m", "1h"):
        rows = []
        for i in range(30):
            price = Decimal("100") + Decimal(i)
            start = now - timedelta(minutes=(30 - i) * 5)
            rows.append(Candle("BTCUSDT", interval, start, start + timedelta(minutes=1),
                               price, price + 1, price - 1, price, Decimal("10"), True))
        data[interval] = tuple(rows)
    return MarketSnapshot("BTCUSDT", now, data, Decimal("130"), "test")

@pytest.mark.asyncio
async def test_multi_timeframe_strategy_returns_aligned_long():
    result = await MultiTimeframeTrendStrategy().evaluate(_snapshot_for_strategy())
    assert result.action == TradeAction.LONG
    assert result.confidence > 0

@pytest.mark.asyncio
async def test_paper_adapter_is_idempotent_and_reduce_only():
    adapter = PaperExecutionAdapter(starting_balance=Decimal("1000"), leverage=Decimal("5"))
    order = await adapter.submit_entry(symbol="BTCUSDT", side="BUY", notional="500",
                                        reference_price="100", client_order_id="entry-1")
    again = await adapter.submit_entry(symbol="BTCUSDT", side="BUY", notional="500",
                                        reference_price="100", client_order_id="entry-1")
    assert order == again
    assert Decimal(adapter.positions["BTCUSDT"]["quantity"]) == Decimal("5")
    close = await adapter.close_position(symbol="BTCUSDT", quantity="2",
                                          reference_price="110", client_order_id="close-1")
    assert Decimal(close["realized_pnl"]) == Decimal("20")
    assert Decimal(adapter.positions["BTCUSDT"]["quantity"]) == Decimal("3")
    with pytest.raises(ValueError):
        await adapter.close_position(symbol="BTCUSDT", quantity="4",
                                     reference_price="110", client_order_id="close-2")
