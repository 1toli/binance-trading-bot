"""Safety checks for exchange-side Futures mutations."""

import pytest

from src.config import settings
from src.services.binance_futures_client import BinanceFuturesClient


@pytest.mark.asyncio
async def test_dry_run_blocks_order_cancellation_before_network(monkeypatch):
    monkeypatch.setattr(settings, "DRY_RUN", True)
    monkeypatch.setattr(settings, "BINANCE_TESTNET", True)
    client = BinanceFuturesClient()

    with pytest.raises(RuntimeError, match="DRY_RUN"):
        await client.cancel_order("BTCUSDT", 123)

    assert client.session is None
