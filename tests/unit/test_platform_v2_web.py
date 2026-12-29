from decimal import Decimal
from datetime import datetime, timezone
import pytest
from fastapi.testclient import TestClient
import src.platform_v2.web as web
from src.platform_v2.contracts import Candle, MarketSnapshot


class FakeExecution:
    async def reconcile_account(self, symbol=None):
        return {"available_balance": "1000", "realized_pnl": "0", "open_positions": {},
                "reconciled": True, "canTrade": True, "openOrders": [],
                "openAlgoOrders": [], "positions": []}

    async def prepare_symbol(self, *, symbol, leverage):
        return {"symbol": symbol, "prepared": True}

    async def maintain_protection(self, **kwargs):
        return {}

    async def cancel_open_entries(self, *, symbol):
        return ["v2_test"]


class FakeOrchestrator:
    stop_loss_pct = Decimal("0.01")
    take_profit_pct = Decimal("0.02")

    async def evaluate_and_execute(self, *, symbol, proposed_notional):
        return {"status": "submitted", "symbol": symbol, "notional": str(proposed_notional)}


class FakeMarket:
    async def snapshot(self, symbol, intervals):
        now = datetime.now(timezone.utc)
        candle = Candle(symbol, "5m", now, now, Decimal("99"), Decimal("101"),
                        Decimal("98"), Decimal("100"), Decimal("10"), True)
        return MarketSnapshot(symbol, now, {"5m": (candle,)}, Decimal("100"), "test")

class FakeMarketStream:
    async def ensure_symbol(self, symbol):
        return None
    def get_mark_price(self, symbol):
        return None
    def health(self, symbol=None):
        return {"connected": False}

class FakeRuntime:
    execution = FakeExecution()
    orchestrator = FakeOrchestrator()
    market = FakeMarket()
    market_stream = FakeMarketStream()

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
        service_worker = client.get("/sw.js")
        assert service_worker.status_code == 200
        assert "notificationclick" in service_worker.text
        assert service_worker.headers["service-worker-allowed"] == "/"
        manifest = client.get("/manifest.webmanifest")
        assert manifest.status_code == 200
        assert manifest.json()["display"] == "standalone"
        market = client.get("/api/v2/market/snapshot?symbol=BTCUSDT", headers=headers)
        assert market.status_code == 200
        assert market.json()["mark_price"] == "100"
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
        lightweight = client.get("/api/v2/demo/automation/status", headers=headers)
        assert lightweight.status_code == 200
        assert lightweight.json()["automation"]["running"] is False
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
        revoked = client.post("/api/v2/demo/authorize", headers=headers,
                              json={"authorized": False}).json()
        assert revoked["authorized"] is False
        assert revoked["cancelled_pending_entries"] == ["v2_test"]
        stopped_status = client.get("/api/v2/demo/status", headers=headers).json()
        assert stopped_status["automation"]["running"] is False



def test_market_snapshot_returns_rest_candles_and_stream_health(monkeypatch):
    async def runtime_factory(**kwargs):
        return FakeRuntime()

    token = "m" * 24
    monkeypatch.setattr(web, "create_paper_runtime", runtime_factory)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.setenv("V2_DASHBOARD_TOKEN", token)
    monkeypatch.delenv("V2_DEMO_ENABLED", raising=False)
    with TestClient(web.create_app()) as client:
        response = client.get(
            "/api/v2/market/snapshot?symbol=BTCUSDT",
            headers={"Authorization": "Bearer " + token},
        )
        assert response.status_code == 200
        payload = response.json()
        assert payload["symbol"] == "BTCUSDT"
        assert payload["price_source"] == "rest_fallback"
        assert payload["candles"]["5m"][0]["close"] == "100"
        assert payload["stream_health"]["connected"] is False



def test_demo_unknown_order_ack_requires_healthy_exchange_reconciliation(monkeypatch):
    class ReconcileExecution(FakeExecution):
        async def reconcile_account(self, symbol=None):
            return {"reconciled": True, "canTrade": True,
                    "openOrders": [], "openAlgoOrders": [], "positions": []}

    class RiskContext:
        user_authorized = False
        leverage = Decimal("1")

    class FakeAutomation:
        symbols = ("BTCUSDT",)
        running = False
        async def stop(self): return None
        async def start(self): return None
        def status(self): return {"running": False, "symbols": ["BTCUSDT"]}

    class FakeAudit:
        async def record(self, *args, **kwargs):
            return None

    class DemoRuntime:
        execution = ReconcileExecution()
        risk_context = RiskContext()
        automation = FakeAutomation()
        orchestrator = FakeOrchestrator()
        audit = FakeAudit()
        async def close(self): return None

    async def demo_factory(**kwargs):
        return DemoRuntime()

    async def paper_factory(**kwargs):
        return FakeRuntime()

    token = "r" * 24
    monkeypatch.setattr(web, "create_paper_runtime", paper_factory)
    monkeypatch.setattr(web, "create_demo_runtime", demo_factory)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.setenv("V2_DASHBOARD_TOKEN", token)
    monkeypatch.setenv("V2_DEMO_ENABLED", "true")
    monkeypatch.setenv("BINANCE_FUTURES_DEMO_API_KEY", "demo-key")
    monkeypatch.setenv("BINANCE_FUTURES_DEMO_API_SECRET", "demo-secret")
    with TestClient(web.create_app()) as client:
        headers = {"Authorization": "Bearer " + token}
        denied = client.post("/api/v2/demo/reconcile/acknowledge", headers=headers,
                             json={"symbol": "BTCUSDT", "exchange_checked": False})
        assert denied.status_code == 400
        DemoRuntime.automation.is_running = True
        running_blocked = client.post(
            "/api/v2/demo/reconcile/acknowledge", headers=headers,
            json={"symbol": "BTCUSDT", "exchange_checked": True},
        )
        assert running_blocked.status_code == 409
        DemoRuntime.automation.is_running = False
        accepted = client.post("/api/v2/demo/reconcile/acknowledge", headers=headers,
                               json={"symbol": "BTCUSDT", "exchange_checked": True})
        assert accepted.status_code == 200
        assert accepted.json()["status"] == "reconciled"
