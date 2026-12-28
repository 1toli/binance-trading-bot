"""Tests for the explicit live AI authorization state."""

import asyncio

import pytest

from src.services.runtime_settings import RuntimeSettings


@pytest.mark.asyncio
async def test_live_ai_authorization_defaults_to_disabled():
    runtime = RuntimeSettings()
    assert runtime.live_ai_authorized is False
    assert runtime.get_all_settings()["live_ai_authorized"] is False
    await runtime.set_live_ai_authorized(True, changed_by="test-user")
    runtime.reset_to_defaults()
    assert runtime.live_ai_authorized is False


@pytest.mark.asyncio
async def test_live_ai_authorization_can_be_granted_and_revoked():
    runtime = RuntimeSettings()

    assert await runtime.set_live_ai_authorized(True, changed_by="test-user")
    assert runtime.live_ai_authorized is True

    assert await runtime.set_live_ai_authorized(False, changed_by="test-user")
    assert runtime.live_ai_authorized is False

    history = runtime.get_change_history()
    assert history[0]["key"] == "live_ai_authorized"
    assert history[0]["new_value"] is False
    assert history[1]["new_value"] is True


@pytest.mark.asyncio
async def test_trading_switch_revocation_waits_for_inflight_entry_lock():
    runtime = RuntimeSettings()
    await runtime.set_trading_enabled(True)

    await runtime.entry_execution_lock.acquire()
    revoke_task = asyncio.create_task(
        runtime.set_trading_enabled(False, changed_by="test-revoke")
    )
    await asyncio.sleep(0)
    assert not revoke_task.done()

    runtime.entry_execution_lock.release()
    assert await revoke_task is True
    assert runtime.trading_enabled is False


@pytest.mark.asyncio
async def test_live_consent_revocation_waits_for_inflight_entry_lock():
    runtime = RuntimeSettings()
    await runtime.set_live_ai_authorized(True)

    await runtime.entry_execution_lock.acquire()
    revoke_task = __import__("asyncio").create_task(
        runtime.set_live_ai_authorized(False, changed_by="test-revoke")
    )
    await __import__("asyncio").sleep(0)
    assert not revoke_task.done()

    runtime.entry_execution_lock.release()
    assert await revoke_task is True
    assert runtime.live_ai_authorized is False


@pytest.mark.asyncio
async def test_dry_run_change_waits_for_inflight_entry_lock(monkeypatch):
    from src.config import settings

    runtime = RuntimeSettings()
    monkeypatch.setattr(settings, "DRY_RUN", False)
    await runtime.set_dry_run(False)

    await runtime.entry_execution_lock.acquire()
    toggle_task = asyncio.create_task(
        runtime.set_dry_run(True, changed_by="test-safety-toggle")
    )
    await asyncio.sleep(0)
    assert not toggle_task.done()

    runtime.entry_execution_lock.release()
    assert await toggle_task is True
    assert runtime.dry_run is True
    assert settings.DRY_RUN is True
