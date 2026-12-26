"""Runtime dry-run changes must update exchange-side safety guards."""

import pytest

from src.config import settings
from src.services.runtime_settings import RuntimeSettings


@pytest.mark.asyncio
async def test_runtime_dry_run_updates_static_exchange_guard(monkeypatch):
    monkeypatch.setattr(settings, "DRY_RUN", True)
    runtime = RuntimeSettings()

    await runtime.set_dry_run(False, changed_by="unit-test")

    assert runtime.dry_run is False
    assert settings.DRY_RUN is False

    await runtime.set_dry_run(False, changed_by="unit-test")
    assert runtime.dry_run is False
    assert settings.DRY_RUN is False

    runtime.reset_to_defaults()
    assert runtime.dry_run is True
    assert settings.DRY_RUN is True
