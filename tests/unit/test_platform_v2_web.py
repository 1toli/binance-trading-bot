from decimal import Decimal
import pytest
from fastapi.testclient import TestClient
import src.platform_v2.web as web


class FakeExecution:
    async def reconcile_account(self):
        return {"available_balance": "1000", "realized_pnl": "0", "open_positions": {}}


class FakeOrchestrator:
    async def evaluate_and_execute(self, *, symbol, proposed_notional):
        return {"status": "submitted", "symbol": symbol, "notional": str(proposed_notional)}


class FakeRuntime:
    execution = FakeExecution()
    orchestrator = FakeOrchestrator()

    async def close(self):
        pass


@pytest.mark.parametrize("token", ["x" * 24])
def test_mobile_api_requires_bearer_and_is_paper_only(monkeypatch, token):
    async def runtime_factory(**kwargs):
        return FakeRuntime()

    monkeypatch.setattr(web, "create_paper_runtime", runtime_factory)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.setenv("V2_DASHBOARD_TOKEN", token)
    monkeypatch.delenv("V2_DEMO_ENABLED", raising=False)
    monkeypatch.delenv("V2_DEMO_USER_AUTHORIZED", raising=False)
    with TestClient(web.create_app()) as client:
        assert client.get("/api/v2/status").status_code == 401
        headers = {"Authorization": "Bearer " + token}
        response = client.get("/api/v2/status", headers=headers)
        assert response.status_code == 200
        assert response.json()["mode"] == "PAPER"
        assert response.json()["demo_enabled"] is False
        result = client.post("/api/v2/evaluate", headers=headers,
                             json={"symbol": "btcusdt", "proposed_notional": "20"})
        assert result.status_code == 200
        assert result.json()["symbol"] == "BTCUSDT"
        invalid = client.post("/api/v2/evaluate", headers=headers,
                              json={"symbol": "BTCUSD", "proposed_notional": "20"})
        assert invalid.status_code == 422
        demo_status = client.get("/api/v2/demo/status", headers=headers)
        assert demo_status.status_code == 200
        assert demo_status.json()["enabled"] is False
        blocked = client.post("/api/v2/demo/evaluate", headers=headers,
                              json={"symbol": "BTCUSDT", "proposed_notional": "20"})
        assert blocked.status_code == 409


def test_env_flag_rejects_ambiguous_values(monkeypatch):
    monkeypatch.setenv("V2_DEMO_ENABLED", "maybe")
    with pytest.raises(RuntimeError, match="explicit boolean"):
        web._env_flag("V2_DEMO_ENABLED")
