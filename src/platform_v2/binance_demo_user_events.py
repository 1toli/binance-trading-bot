"""Fail-closed normalization and deduplication for USD-M private account events.

This module deliberately does not guess Demo WebSocket hosts. The REST Demo
adapter and the private-stream transport are kept separate until Binance
publishes/validates the Demo stream endpoint used by the account.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


class DemoUserEventState:
    """Track private order/account events and expose freshness for risk gating."""

    def __init__(self, *, max_age_seconds: int = 30, dedupe_capacity: int = 5000):
        if max_age_seconds < 1 or dedupe_capacity < 1:
            raise ValueError("Freshness and dedupe limits must be positive")
        self.max_age_seconds = max_age_seconds
        self.dedupe_capacity = dedupe_capacity
        self.last_event_at: datetime | None = None
        self.last_event_type: str | None = None
        self.order_events = 0
        self.account_events = 0
        self.unknown_events = 0
        self.duplicate_events = 0
        self.invalid_events = 0
        self.stream_expired = False
        self._seen: dict[str, None] = {}

    @staticmethod
    def _event_key(event: dict[str, Any]) -> str:
        event_type = str(event.get("e", ""))
        if event_type == "ORDER_TRADE_UPDATE":
            order = event.get("o") or {}
            return ":".join((event_type, str(order.get("s", "")),
                             str(order.get("i", "")), str(order.get("t", "")),
                             str(order.get("X", "")), str(event.get("E", ""))))
        return ":".join((event_type, str(event.get("E", "")),
                         str(event.get("T", ""))))

    def reset_stream(self) -> None:
        """Mark a newly-created listenKey as awaiting its first valid event."""
        self.stream_expired = False
        self.last_event_at = None
        self.last_event_type = None

    def ingest(self, event: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(event, dict) or not isinstance(event.get("e"), str):
            self.invalid_events += 1
            return {"accepted": False, "reason": "invalid_event"}
        event_type = event["e"]
        if event_type == "listenKeyExpired":
            self.stream_expired = True
            return {"accepted": True, "event_type": event_type, "requires_reconnect": True}
        if event_type not in {"ORDER_TRADE_UPDATE", "ACCOUNT_UPDATE"}:
            self.unknown_events += 1
            return {"accepted": False, "reason": "unsupported_event"}
        if event_type == "ORDER_TRADE_UPDATE":
            order = event.get("o")
            if not isinstance(order, dict) or not order.get("s") or not order.get("X"):
                self.invalid_events += 1
                return {"accepted": False, "reason": "invalid_order_event"}
        elif not isinstance(event.get("a"), dict):
            self.invalid_events += 1
            return {"accepted": False, "reason": "invalid_account_event"}

        key = self._event_key(event)
        if key in self._seen:
            self.duplicate_events += 1
            return {"accepted": False, "reason": "duplicate_event"}
        self._seen[key] = None
        if len(self._seen) > self.dedupe_capacity:
            self._seen.pop(next(iter(self._seen)))
        self.last_event_at = datetime.now(timezone.utc)
        self.last_event_type = event_type
        if event_type == "ORDER_TRADE_UPDATE":
            self.order_events += 1
        else:
            self.account_events += 1
        return {
            "accepted": True,
            "event_type": event_type,
            "symbol": (event.get("o") or {}).get("s"),
            "order_status": (event.get("o") or {}).get("X"),
            "execution_type": (event.get("o") or {}).get("x"),
        }

    def healthy(self, *, now: datetime | None = None) -> bool:
        if self.stream_expired or self.last_event_at is None:
            return False
        current = now or datetime.now(timezone.utc)
        age = (current - self.last_event_at).total_seconds()
        return -2 <= age <= self.max_age_seconds

    def health(self, *, now: datetime | None = None) -> dict[str, Any]:
        age = None
        if self.last_event_at is not None:
            current = now or datetime.now(timezone.utc)
            age = (current - self.last_event_at).total_seconds()
        return {
            "healthy": self.healthy(now=now),
            "last_event_at": self.last_event_at.isoformat() if self.last_event_at else None,
            "last_event_age_seconds": age,
            "last_event_type": self.last_event_type,
            "order_events": self.order_events,
            "account_events": self.account_events,
            "unknown_events": self.unknown_events,
            "duplicate_events": self.duplicate_events,
            "invalid_events": self.invalid_events,
            "stream_expired": self.stream_expired,
        }
