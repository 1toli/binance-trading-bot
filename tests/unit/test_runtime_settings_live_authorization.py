"""Tests for the explicit live AI authorization state."""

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
