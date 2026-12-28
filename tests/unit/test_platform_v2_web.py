from decimal import Decimal
import pytest
from fastapi.testclient import TestClient
import src.platform_v2.web as web


class FakeExecution:
    async def reconcile_account(self):
        return {"available_balance": "1000", "realized_pnl": "0", "open_positions": {}}

    async def prepare_symbol(self, *, symbol, leverage):
        return {"symbol": symbol, "prepared": True}

    async def maintain_protection(self, **kwargs):
        return {}


class FakeOrchestrator:
    stop_loss_pct = Decimal("0.01")
    take_profit_pct = Decimal("0.02")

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



def test_demo_requires_server_enable_and_explicit_session_authorization(monkeypatch):
    class RiskContext:
        user_authorized = False
        leverage = Decimal("1")

    async def noop(*args, **kwargs):
        return None

    class FakeAutomation:
        def __init__(self):
            self.is_running = False
            self.symbols = ("BTCUSDT",)
        @property
        def running(self):
            return self.is_running
        async def start(self):
            self.is_running = True
        async def stop(self):
            self.is_running = False
        def status(self):
            return {"running": self.is_running, "symbols": ["BTCUSDT"],
                    "interval_seconds": 60, "last_results": {}}

    class DemoRuntime(FakeRuntime):
        risk_context = RiskContext()
        audit = type("Audit", (), {"record": noop})()
        automation = FakeAutomation()

    async def demo_factory(**kwargs):
        assert kwargs["trading_enabled"] is True
        assert kwargs["user_authorized"] is False
        return DemoRuntime()

    async def paper_factory(**kwargs):
        return FakeRuntime()

    token = "d" * 24
    monkeypatch.setattr(web, "create_paper_runtime", paper_factory)
    monkeypatch.setattr(web, "create_demo_runtime", demo_factory)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.setenv("V2_DASHBOARD_TOKEN", token)
    monkeypatch.setenv("V2_DEMO_ENABLED", "true")
    monkeypatch.setenv("BINANCE_FUTURES_DEMO_API_KEY", "demo-key")
    monkeypatch.setenv("BINANCE_FUTURES_DEMO_API_SECRET", "demo-secret")
    headers = {"Authorization": "Bearer " + token}
    with TestClient(web.create_app()) as client:
        status = client.get("/api/v2/demo/status", headers=headers).json()
        assert status["enabled"] is True
        assert status["authorized"] is False
        blocked = client.post("/api/v2/demo/evaluate", headers=headers,
                              json={"symbol": "BTCUSDT", "proposed_notional": "20"})
        assert blocked.status_code == 403
        assert client.post("/api/v2/demo/authorize", headers=headers,
                           json={"authorized": True}).json()["authorized"] is True
        authorized_status = client.get("/api/v2/demo/status", headers=headers).json()
        assert authorized_status["authorized"] is True
        assert authorized_status["automation"]["running"] is True
        duplicate = client.post("/api/v2/demo/evaluate", headers=headers,
                                json={"symbol": "BTCUSDT", "proposed_notional": "20"})
        assert duplicate.status_code == 409
        assert client.post("/api/v2/demo/authorize", headers=headers,
                           json={"authorized": False}).json()["authorized"] is False
        stopped_status = client.get("/api/v2/demo/status", headers=headers).json()
        assert stopped_status["automation"]["running"] is False
