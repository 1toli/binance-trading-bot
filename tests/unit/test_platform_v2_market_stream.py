import pytest
from src.platform_v2.binance_market_stream import BinanceUsdMFuturesStream

@pytest.mark.asyncio
async def test_public_stream_builds_combined_stream_url_and_reports_health():
    received = []
    async def handler(event):
        received.append(event)
    stream = BinanceUsdMFuturesStream(symbol="BTCUSDT", intervals=("5m", "15m"),
                                       testnet=True, on_event=handler)
    assert stream.url.startswith("wss://demo-fstream.binance.com/stream?")
    assert "btcusdt@kline_5m" in stream.url
    assert "btcusdt@markPrice@1s" in stream.url
    await stream._dispatch({"e": "markPriceUpdate", "p": "100"})
    assert received[0]["e"] == "markPriceUpdate"
    health = stream.health()
    assert health["message_count"] == 1
    assert health["connected"] is False



def test_live_market_stream_uses_new_binance_market_route():
    stream = BinanceUsdMFuturesStream(
        symbol="BTCUSDT", intervals=("5m",), testnet=False,
    )
    assert stream.url.startswith("wss://fstream.binance.com/market/stream?")
