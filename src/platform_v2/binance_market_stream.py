"""Reconnectable public USD-M futures WebSocket stream; no credentials required."""
from __future__ import annotations
import asyncio
import inspect
import json
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable
import websockets

EventHandler = Callable[[dict[str, Any]], Awaitable[None] | None]

class BinanceUsdMFuturesStream:
    def __init__(self, *, symbol: str, intervals: tuple[str, ...] = ("5m", "15m", "1h"),
                 testnet: bool = True, on_event: EventHandler | None = None,
                 max_backoff_seconds: float = 30.0):
        if not symbol or not intervals:
            raise ValueError("Symbol and intervals are required")
        self.symbol = symbol.lower()
        self.intervals = intervals
        self.base_url = ("wss://demo-fstream.binance.com" if testnet
                         else "wss://fstream.binance.com/market")
        streams = [f"{self.symbol}@kline_{interval}" for interval in intervals]
        streams.append(f"{self.symbol}@markPrice@1s")
        self.url = self.base_url + "/stream?streams=" + "/".join(streams)
        self.on_event = on_event
        self.max_backoff_seconds = max_backoff_seconds
        self.connected = False
        self.last_message_at: datetime | None = None
        self.reconnect_count = 0
        self.message_count = 0
        self.callback_errors = 0
        self.last_error: str | None = None
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name=f"binance-stream-{self.symbol}")

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        self.connected = False

    async def _dispatch(self, event: dict[str, Any]) -> None:
        self.message_count += 1
        self.last_message_at = datetime.now(timezone.utc)
        if self.on_event is not None:
            try:
                result = self.on_event(event)
                if inspect.isawaitable(result):
                    await result
            except Exception as exc:
                self.callback_errors += 1
                self.last_error = type(exc).__name__

    async def _run(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    self.url, ping_interval=20, ping_timeout=20, close_timeout=5,
                    max_queue=1000,
                ) as socket:
                    self.connected = True
                    self.last_error = None
                    backoff = 1.0
                    async for raw in socket:
                        if self._stop.is_set():
                            break
                        try:
                            packet = json.loads(raw)
                            event = packet.get("data", packet)
                            if isinstance(event, dict):
                                await self._dispatch(event)
                        except (ValueError, TypeError):
                            self.last_error = "invalid_stream_payload"
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = type(exc).__name__
            finally:
                self.connected = False
            if self._stop.is_set():
                break
            self.reconnect_count += 1
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(self.max_backoff_seconds, backoff * 2)

    def health(self) -> dict[str, Any]:
        return {
            "connected": self.connected,
            "last_message_at": self.last_message_at.isoformat() if self.last_message_at else None,
            "message_count": self.message_count,
            "reconnect_count": self.reconnect_count,
            "callback_errors": self.callback_errors,
            "last_error": self.last_error,
        }
