"""Sequential, explicitly started autonomous evaluation loop for Demo trading."""
from __future__ import annotations

import asyncio
import re
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Awaitable, Callable

from .orchestrator import TradingOrchestrator
from .audit import SQLiteAuditLog


class AutonomousTradingLoop:
    def __init__(self, *, orchestrator: TradingOrchestrator,
                 audit: SQLiteAuditLog, symbols: tuple[str, ...],
                 proposed_notional: Decimal, interval_seconds: int = 60,
                 maintenance: Callable[[], Awaitable[Any]] | None = None):
        normalized = tuple(dict.fromkeys(s.strip().upper() for s in symbols if s.strip()))
        if not normalized or any(not re.fullmatch(r"[A-Z0-9]{2,16}USDT", s) for s in normalized):
            raise ValueError("At least one USDT perpetual symbol is required")
        if not proposed_notional.is_finite() or proposed_notional <= 0:
            raise ValueError("Autonomous order notional must be finite and positive")
        if interval_seconds < 10:
            raise ValueError("Autonomous scan interval must be at least 10 seconds")
        self.orchestrator = orchestrator
        self.audit = audit
        self.symbols = normalized
        self.proposed_notional = proposed_notional
        self.interval_seconds = interval_seconds
        self.maintenance = maintenance
        self.last_cycle_at: datetime | None = None
        self.last_results: dict[str, Any] = {}
        self.last_error: str | None = None
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done() and not self._stop.is_set()

    async def start(self) -> None:
        if self.running:
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="v2-demo-autonomous-loop")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await self._task
            self._task = None

    async def _run(self) -> None:
        while not self._stop.is_set():
            self.last_cycle_at = datetime.now(timezone.utc)
            if self.maintenance is not None:
                try:
                    maintenance_result = await self.maintenance()
                    await self.audit.record("autonomous_protection_maintenance", {
                        "result": maintenance_result,
                    })
                except Exception as exc:
                    self.last_error = type(exc).__name__
                    try:
                        await self.audit.record("autonomous_protection_maintenance_error", {
                            "error_type": type(exc).__name__,
                        })
                    except Exception:
                        pass
            for symbol in self.symbols:
                if self._stop.is_set():
                    break
                try:
                    result = await self.orchestrator.evaluate_and_execute(
                        symbol=symbol, proposed_notional=self.proposed_notional,
                    )
                    self.last_results[symbol] = result
                    await self.audit.record("autonomous_cycle_result", {
                        "symbol": symbol, "result": result,
                    })
                    self.last_error = None
                except Exception as exc:
                    self.last_error = type(exc).__name__
                    try:
                        await self.audit.record("autonomous_cycle_error", {
                            "symbol": symbol, "error_type": type(exc).__name__,
                        })
                    except Exception:
                        pass
            if self._stop.is_set():
                break
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.interval_seconds)
            except asyncio.TimeoutError:
                pass

    def status(self) -> dict[str, Any]:
        return {
            "running": self.running,
            "symbols": list(self.symbols),
            "proposed_notional": str(self.proposed_notional),
            "interval_seconds": self.interval_seconds,
            "last_cycle_at": self.last_cycle_at.isoformat() if self.last_cycle_at else None,
            "last_results": self.last_results,
            "last_error": self.last_error,
        }
