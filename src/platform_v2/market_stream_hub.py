"""Live public market stream hub with REST fallback and per-symbol health."""
from __future__ import annotations

import re
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from .binance_market_stream import BinanceUsdMFuturesStream


class MarketStreamHub:
    def __init__(self, *, symbols: tuple[str, ...] = (),
                 intervals: tuple[str, ...] = ("5m", "15m", "1h"),
                 max_price_age_seconds: int = 5):
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols))
        if any(not re.fullmatch(r"[A-Z0-9]{2,16}USDT", s) for s in self.symbols):
            raise ValueError("Market stream supports USDT perpetual symbols only")
        self.intervals = intervals
        self.max_price_age_seconds = max_price_age_seconds
        self.streams: dict[str, BinanceUsdMFuturesStream] = {}
        self.prices: dict[str, dict[str, Any]] = {}
        self.candles: dict[str, dict[str, dict[str, Any]]] = {}
        self.started = False

    async def start(self) -> None:
        if self.started:
            return
        self.started = True
        for symbol in self.symbols:
            await self.ensure_symbol(symbol)

    async def ensure_symbol(self, symbol: str) -> None:
        normalized = symbol.strip().upper()
        if not re.fullmatch(r"[A-Z0-9]{2,16}USDT", normalized):
            raise ValueError("Only USDT perpetual symbols can be streamed")
        if normalized in self.streams:
            return
        stream = BinanceUsdMFuturesStream(
            symbol=normalized, intervals=self.intervals, testnet=False,
            on_event=self._on_event,
        )
        self.streams[normalized] = stream
        if self.started:
            await stream.start()

    async def _on_event(self, event: dict[str, Any]) -> None:
        symbol = str(event.get("s", "")).upper()
        if not symbol:
            return
        event_type = event.get("e")
        event_ms = int(event.get("E", 0))
        if event_type == "markPriceUpdate":
            price = Decimal(str(event.get("p", "0")))
            if price.is_finite() and price > 0:
                self.prices[symbol] = {
                    "mark_price": str(price),
                    "event_time": datetime.fromtimestamp(
                        event_ms / 1000, timezone.utc
                    ).isoformat() if event_ms else datetime.now(timezone.utc).isoformat(),
                }
        elif event_type == "kline":
            kline = event.get("k", {})
            interval = str(kline.get("i", ""))
            if interval not in self.intervals:
                return
            bucket = self.candles.setdefault(symbol, {})
            bucket[interval] = {
                "open_time": int(kline.get("t", 0)),
                "close_time": int(kline.get("T", 0)),
                "open": str(kline.get("o", "0")),
                "high": str(kline.get("h", "0")),
                "low": str(kline.get("l", "0")),
                "close": str(kline.get("c", "0")),
                "volume": str(kline.get("v", "0")),
                "closed": bool(kline.get("x", False)),
            }

    def get_mark_price(self, symbol: str) -> dict[str, Any] | None:
        item = self.prices.get(symbol.upper())
        if not item:
            return None
        try:
            event_time = datetime.fromisoformat(item["event_time"])
            age = (datetime.now(timezone.utc) - event_time).total_seconds()
        except (ValueError, TypeError, KeyError):
            return None
        if age < -2 or age > self.max_price_age_seconds:
            return None
        return dict(item)

    def health(self, symbol: str | None = None) -> dict[str, Any]:
        if symbol:
            stream = self.streams.get(symbol.upper())
            return stream.health() if stream else {"connected": False, "last_error": "not_started"}
        return {key: stream.health() for key, stream in self.streams.items()}

    async def stop(self) -> None:
        streams = list(self.streams.values())
        self.streams.clear()
        self.started = False
        for stream in streams:
            await stream.stop()
