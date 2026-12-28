"""Unit tests for structured AI trade decisions and fail-closed behavior."""
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.services.ai_service import AIService


@pytest.mark.asyncio
async def test_ai_trade_decision_accepts_valid_structured_json():
    service = AIService()
    service._enabled = True
    service._client = SimpleNamespace(messages=SimpleNamespace(
        create=Mock(return_value=SimpleNamespace(
            content=[SimpleNamespace(type="text", text='{"action":"LONG","confidence":0.82,"reason":"Trend agrees"}')],
            usage=SimpleNamespace(input_tokens=100, output_tokens=30),
        ))
    ))
    service._check_budget = AsyncMock(return_value=True)
    service._update_token_usage = AsyncMock()
    service._log_usage = AsyncMock()

    result = await service.generate_trade_decision({"symbol": "BTCUSDT"})

    assert result == {"action": "LONG", "confidence": 0.82, "reason": "Trend agrees"}
    service._update_token_usage.assert_awaited_once_with(130)


@pytest.mark.asyncio
async def test_ai_trade_decision_fails_closed_on_invalid_json():
    service = AIService()
    service._enabled = True
    service._client = SimpleNamespace(messages=SimpleNamespace(
        create=Mock(return_value=SimpleNamespace(
            content=[SimpleNamespace(type="text", text="not json")],
            usage=SimpleNamespace(input_tokens=10, output_tokens=10),
        ))
    ))
    service._check_budget = AsyncMock(return_value=True)

    result = await service.generate_trade_decision({"symbol": "BTCUSDT"})

    assert result["action"] == "HOLD"


@pytest.mark.asyncio
async def test_ai_trade_decision_fails_closed_when_disabled_or_over_budget():
    service = AIService()
    service._enabled = False
    assert (await service.generate_trade_decision({}))["action"] == "HOLD"

    service._enabled = True
    service._client = SimpleNamespace(messages=SimpleNamespace(create=Mock()))
    service._check_budget = AsyncMock(return_value=False)
    result = await service.generate_trade_decision({})
    assert result["action"] == "HOLD"
    service._client.messages.create.assert_not_called()
