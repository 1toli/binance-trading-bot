"""Public Binance USD-M futures REST market-data adapter (no API key needed)."""
from __future__ import annotations
from datetime import datetime, timezone
from decimal import Decimal
from typing import Sequence
import aiohttp
from .contracts import Candle, MarketSnapshot

class BinanceUsdMFuturesMarketData:
    def __init__(self, *, testnet: bool = True, timeout_seconds: int = 8,
                 session: aiohttp.ClientSession | None = None):
        self.base_url = ("https://testnet.binancefuture.com" if testnet
                         else "https://fapi.binance.com")
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self._session = session
        self._owns_session = session is None

    async def _get_json(self, path: str, params: dict) -> object:
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=self.timeout)
        async with self._session.get(self.base_url + path, params=params) as response:
            response.raise_for_status()
            return await response.json()

    async def snapshot(self, symbol: str, intervals: Sequence[str]) -> MarketSnapshot:
        if not symbol or not intervals:
            raise ValueError("Symbol and at least one interval are required")
        observed_at = datetime.now(timezone.utc)
        candles: dict[str, tuple[Candle, ...]] = {}
        for interval in intervals:
            rows = await self._get_json("/fapi/v1/klines", {
                "symbol": symbol.upper(), "interval": interval, "limit": 100,
            })
            parsed = []
            for row in rows:
                open_time = datetime.fromtimestamp(int(row[0]) / 1000, timezone.utc)
                close_time = datetime.fromtimestamp(int(row[6]) / 1000, timezone.utc)
                parsed.append(Candle(
                    symbol=symbol.upper(), interval=interval,
                    open_time=open_time, close_time=close_time,
                    open=Decimal(row[1]), high=Decimal(row[2]), low=Decimal(row[3]),
                    close=Decimal(row[4]), volume=Decimal(row[5]),
                    closed=close_time < observed_at,
                ))
            candles[interval] = tuple(parsed)
        premium = await self._get_json("/fapi/v1/premiumIndex", {"symbol": symbol.upper()})
        mark_price = Decimal(premium["markPrice"])
        snapshot = MarketSnapshot(symbol.upper(), observed_at, candles, mark_price,
                                  "binance_usdm_testnet" if "testnet" in self.base_url else "binance_usdm")
        snapshot.validate()
        return snapshot

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None
