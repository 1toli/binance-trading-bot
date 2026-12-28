"""SQLite audit sink with recursive credential-field redaction."""
from __future__ import annotations
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping
import aiosqlite

_SENSITIVE_PARTS = ("api_key", "secret", "password", "token", "authorization", "signature")

def _redact(value: Any) -> Any:
    if isinstance(value, Mapping):
        cleaned = {}
        for key, item in value.items():
            name = str(key).lower().replace("-", "_")
            cleaned[str(key)] = "[REDACTED]" if any(part in name for part in _SENSITIVE_PARTS) else _redact(item)
        return cleaned
    if isinstance(value, (list, tuple)):
        return [_redact(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)

class SQLiteAuditLog:
    def __init__(self, path: str = "data/platform_v2_audit.sqlite3"):
        self.path = path
        self._initialized = False

    async def initialize(self) -> None:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        async with aiosqlite.connect(self.path) as db:
            await db.execute("""
                CREATE TABLE IF NOT EXISTS audit_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                )
            """)
            await db.execute("CREATE INDEX IF NOT EXISTS idx_audit_created ON audit_events(created_at)")
            await db.commit()
        self._initialized = True

    async def record(self, event_type: str, payload: Mapping[str, Any]) -> None:
        if not self._initialized:
            await self.initialize()
        safe_payload = _redact(payload)
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "INSERT INTO audit_events(created_at, event_type, payload_json) VALUES (?, ?, ?)",
                (datetime.now(timezone.utc).isoformat(), event_type,
                 json.dumps(safe_payload, sort_keys=True, separators=(",", ":"))),
            )
            await db.commit()
