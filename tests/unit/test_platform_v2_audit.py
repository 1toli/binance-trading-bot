import json
import pytest
import aiosqlite
from src.platform_v2.audit import SQLiteAuditLog

@pytest.mark.asyncio
async def test_audit_log_redacts_sensitive_fields(tmp_path):
    path = tmp_path / "audit.sqlite3"
    audit = SQLiteAuditLog(str(path))
    await audit.record("test", {"api_key": "must-not-persist",
                                "nested": {"client_secret": "hidden", "symbol": "BTCUSDT"}})
    async with aiosqlite.connect(path) as db:
        cursor = await db.execute("SELECT payload_json FROM audit_events")
        row = await cursor.fetchone()
    payload = json.loads(row[0])
    assert payload["api_key"] == "[REDACTED]"
    assert payload["nested"]["client_secret"] == "[REDACTED]"
    assert payload["nested"]["symbol"] == "BTCUSDT"
    assert "must-not-persist" not in row[0]
