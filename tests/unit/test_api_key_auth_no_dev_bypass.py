"""Protected API dependencies must not bypass authentication in development."""

import pytest
from fastapi import HTTPException

from src.api.dependencies import verify_api_key
from src.config import settings


@pytest.mark.asyncio
async def test_missing_api_key_is_rejected_in_development(monkeypatch):
    monkeypatch.setattr(settings, "ENVIRONMENT", "development")

    with pytest.raises(HTTPException) as exc:
        await verify_api_key(None)

    assert exc.value.status_code == 401


@pytest.mark.asyncio
async def test_unknown_api_key_is_rejected_in_development(monkeypatch):
    monkeypatch.setattr(settings, "ENVIRONMENT", "development")

    with pytest.raises(HTTPException) as exc:
        await verify_api_key("not-a-configured-key")

    assert exc.value.status_code == 401


@pytest.mark.asyncio
async def test_read_only_key_cannot_access_model_write_routes(monkeypatch):
    from src.api.auth import AuthConfig

    monkeypatch.setattr(
        AuthConfig,
        "API_KEYS",
        {"dashboard-key": {"name": "mobile_dashboard", "scope": "read_only"}},
    )

    with pytest.raises(HTTPException) as exc:
        await verify_api_key("dashboard-key")

    assert exc.value.status_code == 403


@pytest.mark.asyncio
async def test_trading_key_can_access_protected_model_write_routes(monkeypatch):
    from src.api.auth import AuthConfig

    monkeypatch.setattr(
        AuthConfig,
        "API_KEYS",
        {"trading-key": {"name": "operator", "scope": "trading"}},
    )

    assert await verify_api_key("trading-key") == "operator"
