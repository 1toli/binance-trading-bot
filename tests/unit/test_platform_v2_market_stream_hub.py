from datetime import datetime, timezone
import pytest

from src.platform_v2.market_stream_hub import MarketStreamHub


@pytest.mark.asyncio
async def test_market_stream_hub_caches_fresh_mark_price_and_candle():
    hub = MarketStreamHub(symbols=("BTCUSDT",))
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    await hub._on_event({"e": "markPriceUpdate", "s": "BTCUSDT",
                         "p": "65000.5", "E": now_ms})
    price = hub.get_mark_price("BTCUSDT")
    assert price is not None
    assert price["mark_price"] == "65000.5"
    await hub._on_event({"e": "kline", "s": "BTCUSDT", "E": now_ms,
                         "k": {"i": "5m", "t": now_ms - 300000, "T": now_ms,
                               "o": "65000", "h": "65100", "l": "64900",
                               "c": "65050", "v": "12", "x": False}})
    assert hub.candles["BTCUSDT"]["5m"]["close"] == "65050"
    assert hub.health("BTCUSDT")["connected"] is False


def test_market_stream_hub_rejects_non_usdt_symbols():
    with pytest.raises(ValueError):
        MarketStreamHub(symbols=("BTCUSD",))
