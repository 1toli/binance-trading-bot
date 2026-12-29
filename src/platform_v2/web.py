"""Authenticated mobile API for paper and explicitly enabled Futures Demo runtimes."""
from __future__ import annotations
import hmac
import os
import re
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, field_validator

from .contracts import RiskLimits
from .runtime import PaperRuntime, DemoRuntime, create_paper_runtime, create_demo_runtime

_TOKEN = HTTPBearer(auto_error=False)


class DemoAuthorizationRequest(BaseModel):
    authorized: bool


class ReconciliationAcknowledgementRequest(BaseModel):
    symbol: str
    exchange_checked: bool

    @field_validator("symbol")
    @classmethod
    def validate_symbol(cls, value: str) -> str:
        normalized = value.upper().strip()
        if not re.fullmatch(r"[A-Z0-9]{2,16}USDT", normalized):
            raise ValueError("Only USDT perpetual symbols are supported")
        return normalized


class EvaluateRequest(BaseModel):
    symbol: str
    proposed_notional: Decimal

    @field_validator("symbol")
    @classmethod
    def validate_symbol(cls, value: str) -> str:
        normalized = value.upper().strip()
        if not re.fullmatch(r"[A-Z0-9]{2,16}USDT", normalized):
            raise ValueError("Only USDT perpetual symbols are supported")
        return normalized

    @field_validator("proposed_notional")
    @classmethod
    def validate_notional(cls, value: Decimal) -> Decimal:
        if not value.is_finite() or value <= 0:
            raise ValueError("Notional must be finite and positive")
        return value


def _env_flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off", ""}:
        return False
    raise RuntimeError(f"{name} must be an explicit boolean value")


async def _authorized(request: Request,
                      credentials: HTTPAuthorizationCredentials | None = Depends(_TOKEN)) -> None:
    expected = request.app.state.dashboard_token
    supplied = credentials.credentials if credentials else ""
    if not supplied or not hmac.compare_digest(supplied, expected):
        raise HTTPException(status_code=401, detail="Dashboard authorization required")


def create_app() -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        api_key = os.getenv("ANTHROPIC_API_KEY", "")
        dashboard_token = os.getenv("V2_DASHBOARD_TOKEN", "")
        if not api_key or len(dashboard_token) < 24:
            raise RuntimeError("Set ANTHROPIC_API_KEY and a V2_DASHBOARD_TOKEN of at least 24 characters")
        demo_enabled = _env_flag("V2_DEMO_ENABLED")
        limits = RiskLimits(
            max_position_notional=Decimal(os.getenv("V2_MAX_POSITION_NOTIONAL", "100")),
            max_daily_loss=Decimal(os.getenv("V2_MAX_DAILY_LOSS", "25")),
            max_leverage=Decimal(os.getenv("V2_MAX_LEVERAGE", "3")),
        )
        runtime = await create_paper_runtime(
            anthropic_api_key=api_key,
            risk_limits=limits,
            starting_balance=Decimal(os.getenv("V2_PAPER_BALANCE", "1000")),
            leverage=Decimal(os.getenv("V2_PAPER_LEVERAGE", "1")),
            audit_path=os.getenv("V2_AUDIT_PATH", "data/platform_v2_audit.sqlite3"),
        )
        demo_runtime = None
        try:
            if demo_enabled:
                demo_key = os.getenv("BINANCE_FUTURES_DEMO_API_KEY", "")
                demo_secret = os.getenv("BINANCE_FUTURES_DEMO_API_SECRET", "")
                if not demo_key or not demo_secret:
                    raise RuntimeError("Demo is enabled but Futures Demo API credentials are missing")
                demo_runtime = await create_demo_runtime(
                    anthropic_api_key=api_key,
                    binance_api_key=demo_key,
                    binance_api_secret=demo_secret,
                    risk_limits=limits,
                    leverage=Decimal(os.getenv("V2_DEMO_LEVERAGE", "1")),
                    trading_enabled=True,
                    user_authorized=False,
                    audit_path=os.getenv("V2_DEMO_AUDIT_PATH", "data/platform_v2_demo_audit.sqlite3"),
                    symbols=tuple(x.strip().upper() for x in os.getenv("V2_DEMO_SYMBOLS", "BTCUSDT").split(",") if x.strip()),
                    proposed_notional=Decimal(os.getenv("V2_DEMO_ORDER_NOTIONAL", "25")),
                    scan_interval_seconds=int(os.getenv("V2_DEMO_SCAN_INTERVAL_SECONDS", "60")),
                )
            app.state.runtime = runtime
            app.state.demo_runtime = demo_runtime
            app.state.demo_enabled = demo_enabled
            app.state.dashboard_token = dashboard_token
            yield
        finally:
            if demo_runtime is not None:
                await demo_runtime.close()
            await runtime.close()

    app = FastAPI(title="AI Futures Platform V2", lifespan=lifespan)

    @app.get("/")
    async def mobile_dashboard() -> FileResponse:
        page = Path(__file__).resolve().parents[2] / "templates" / "mobile_v2" / "index.html"
        return FileResponse(page)

    @app.get("/sw.js")
    async def service_worker() -> FileResponse:
        path = Path(__file__).resolve().parents[2] / "templates" / "mobile_v2" / "sw.js"
        return FileResponse(path, media_type="application/javascript",
                            headers={"Service-Worker-Allowed": "/"})

    @app.get("/manifest.webmanifest")
    async def web_manifest() -> FileResponse:
        path = Path(__file__).resolve().parents[2] / "templates" / "mobile_v2" / "manifest.webmanifest"
        return FileResponse(path, media_type="application/manifest+json")

    @app.get("/api/v2/market/snapshot", dependencies=[Depends(_authorized)])
    async def market_snapshot(request: Request, symbol: str = "BTCUSDT") -> dict[str, Any]:
        normalized = symbol.strip().upper()
        if not re.fullmatch(r"[A-Z0-9]{2,16}USDT", normalized):
            raise HTTPException(status_code=422, detail="Only USDT perpetual symbols are supported")
        runtime: PaperRuntime = request.app.state.runtime
        await runtime.market_stream.ensure_symbol(normalized)
        streamed_price = runtime.market_stream.get_mark_price(normalized)
        snapshot = await runtime.market.snapshot(normalized, ("5m", "15m", "1h"))
        snapshot.validate()
        return {
            "symbol": normalized,
            "mark_price": streamed_price["mark_price"] if streamed_price else str(snapshot.mark_price),
            "observed_at": streamed_price["event_time"] if streamed_price else snapshot.observed_at.isoformat(),
            "price_source": "websocket" if streamed_price else "rest_fallback",
            "stream_health": runtime.market_stream.health(normalized),
            "candles": {interval: [
                {"open_time": candle.open_time.isoformat(),
                 "close_time": candle.close_time.isoformat(),
                 "open": str(candle.open), "high": str(candle.high),
                 "low": str(candle.low), "close": str(candle.close),
                 "volume": str(candle.volume), "closed": candle.closed}
                for candle in rows[-20:]
            ] for interval, rows in snapshot.candles.items()},
        }

    @app.get("/api/v2/status", dependencies=[Depends(_authorized)])
    async def status(request: Request) -> dict[str, Any]:
        runtime: PaperRuntime = request.app.state.runtime
        account = await runtime.execution.reconcile_account()
        return {"mode": "PAPER", "live_trading": False, "account": account,
                "market_stream": runtime.market_stream.health(),
                "demo_enabled": request.app.state.demo_enabled}

    @app.post("/api/v2/evaluate", dependencies=[Depends(_authorized)])
    async def evaluate(payload: EvaluateRequest, request: Request) -> dict[str, Any]:
        runtime: PaperRuntime = request.app.state.runtime
        return await runtime.orchestrator.evaluate_and_execute(
            symbol=payload.symbol, proposed_notional=payload.proposed_notional,
        )

    @app.get("/api/v2/demo/status", dependencies=[Depends(_authorized)])
    async def demo_status(request: Request) -> dict[str, Any]:
        runtime: DemoRuntime | None = request.app.state.demo_runtime
        if runtime is None:
            return {"mode": "FUTURES_DEMO", "enabled": False, "authorized": False,
                    "tradable": False, "reason": "Demo is disabled; no exchange orders can be sent"}
        maintenance = await runtime.execution.maintain_protection(
            stop_loss_pct=runtime.orchestrator.stop_loss_pct,
            take_profit_pct=runtime.orchestrator.take_profit_pct,
        )
        account = await runtime.execution.reconcile_account()
        return {"mode": "FUTURES_DEMO", "enabled": True,
                "authorized": runtime.risk_context.user_authorized,
                "tradable": bool(account.get("canTrade")) and account.get("reconciled") is True,
                "automation": runtime.automation.status(),
                "protection_maintenance": maintenance,
                "market_stream": runtime.market_stream.health(), "account": account}

    @app.get("/api/v2/demo/automation/status", dependencies=[Depends(_authorized)])
    async def demo_automation_status(request: Request) -> dict[str, Any]:
        runtime: DemoRuntime | None = request.app.state.demo_runtime
        if runtime is None:
            return {"enabled": False, "authorized": False, "automation": {"running": False}}
        return {"enabled": True, "authorized": runtime.risk_context.user_authorized,
                "automation": runtime.automation.status()}

    @app.post("/api/v2/demo/authorize", dependencies=[Depends(_authorized)])
    async def demo_authorize(payload: DemoAuthorizationRequest, request: Request) -> dict[str, Any]:
        runtime: DemoRuntime | None = request.app.state.demo_runtime
        if runtime is None:
            raise HTTPException(status_code=409, detail="Futures Demo is disabled on the server")
        cancelled_entries: list[str] = []
        protection_maintenance: dict[str, Any] = {}
        if payload.authorized:
            try:
                for symbol in runtime.automation.symbols:
                    await runtime.execution.prepare_symbol(
                        symbol=symbol, leverage=runtime.risk_context.leverage,
                    )
                runtime.risk_context.user_authorized = True
                await runtime.automation.start()
            except Exception as exc:
                runtime.risk_context.user_authorized = False
                raise HTTPException(
                    status_code=409,
                    detail="Demo account preparation failed; no autonomous trading was started: "
                           + type(exc).__name__,
                ) from exc
        else:
            runtime.risk_context.user_authorized = False
            await runtime.automation.stop()
            try:
                for symbol in runtime.automation.symbols:
                    cancelled_entries.extend(
                        await runtime.execution.cancel_open_entries(symbol=symbol)
                    )
                protection_maintenance = await runtime.execution.maintain_protection(
                    stop_loss_pct=runtime.orchestrator.stop_loss_pct,
                    take_profit_pct=runtime.orchestrator.take_profit_pct,
                )
            except Exception as exc:
                try:
                    protection_maintenance = await runtime.execution.maintain_protection(
                        stop_loss_pct=runtime.orchestrator.stop_loss_pct,
                        take_profit_pct=runtime.orchestrator.take_profit_pct,
                    )
                except Exception as maintenance_error:
                    protection_maintenance = {"status": "maintenance_failed",
                                               "error_type": type(maintenance_error).__name__}
                raise HTTPException(
                    status_code=409,
                    detail="Authorization is revoked and automation stopped, but pending entry cancellation/protection verification failed; inspect Demo account manually: "
                           + type(exc).__name__,
                ) from exc
        await runtime.audit.record("demo_user_authorization_changed", {
            "authorized": payload.authorized,
            "cancelled_pending_entries": cancelled_entries,
            "protection_maintenance": protection_maintenance,
        })
        return {"mode": "FUTURES_DEMO", "authorized": payload.authorized,
                "cancelled_pending_entries": cancelled_entries,
                "protection_maintenance": protection_maintenance,
                "message": "Authorization enabled" if payload.authorized else "Authorization revoked"}

    @app.post("/api/v2/demo/evaluate", dependencies=[Depends(_authorized)])
    async def demo_evaluate(payload: EvaluateRequest, request: Request) -> dict[str, Any]:
        runtime: DemoRuntime | None = request.app.state.demo_runtime
        if runtime is None:
            raise HTTPException(status_code=409, detail="Futures Demo automation is disabled")
        if not runtime.risk_context.user_authorized:
            raise HTTPException(status_code=403, detail="Explicit Futures Demo authorization is required")
        if runtime.automation.running:
            raise HTTPException(status_code=409, detail="Autonomous Demo loop is running; manual duplicate evaluation is disabled")
        return await runtime.orchestrator.evaluate_and_execute(
            symbol=payload.symbol, proposed_notional=payload.proposed_notional,
        )


    @app.post("/api/v2/demo/reconcile/acknowledge", dependencies=[Depends(_authorized)])
    async def acknowledge_demo_reconciliation(
        payload: ReconciliationAcknowledgementRequest, request: Request,
    ) -> dict[str, Any]:
        runtime: DemoRuntime | None = request.app.state.demo_runtime
        if runtime is None:
            raise HTTPException(status_code=409, detail="Futures Demo is disabled")
        if not payload.exchange_checked:
            raise HTTPException(status_code=400, detail="Explicit exchange review confirmation is required")
        if runtime.risk_context.user_authorized or runtime.automation.running:
            raise HTTPException(status_code=409, detail="Stop automation and revoke authorization before manual reconciliation")
        maintenance = await runtime.execution.maintain_protection(
            stop_loss_pct=runtime.orchestrator.stop_loss_pct,
            take_profit_pct=runtime.orchestrator.take_profit_pct,
        )
        if maintenance.get(payload.symbol, {}).get("status") == "manual_reconciliation_required":
            raise HTTPException(status_code=409, detail="Multiple protection pairs require manual exchange reconciliation")
        account = await runtime.execution.reconcile_account(symbol=payload.symbol)
        if not account.get("reconciled") or not account.get("canTrade"):
            raise HTTPException(status_code=409, detail="Exchange account reconciliation is not healthy")
        if account.get("openOrders"):
            raise HTTPException(status_code=409, detail="Open regular orders remain; resolve them before acknowledgement")
        position = next((p for p in account.get("positions", [])
                         if p.get("symbol") == payload.symbol
                         and Decimal(str(p.get("positionAmt", "0"))) != 0), None)
        if position is not None:
            if maintenance.get(payload.symbol, {}).get("status") != "protected":
                raise HTTPException(status_code=409, detail="Position protection maintenance is not verified")
            protections = [
                order for order in account.get("openAlgoOrders", [])
                if str(order.get("clientAlgoId", "")).startswith("v2p_")
                and order.get("algoStatus") == "NEW"
                and str(order.get("closePosition", "")).lower() == "true"
            ]
            stop_prefixes = {
                str(order.get("clientAlgoId", ""))[:-3]
                for order in protections
                if order.get("orderType") == "STOP_MARKET"
                and str(order.get("clientAlgoId", "")).endswith("_sl")
            }
            take_prefixes = {
                str(order.get("clientAlgoId", ""))[:-3]
                for order in protections
                if order.get("orderType") == "TAKE_PROFIT_MARKET"
                and str(order.get("clientAlgoId", "")).endswith("_tp")
            }
            if not stop_prefixes.intersection(take_prefixes):
                raise HTTPException(status_code=409, detail="Position protection is not fully verified")
        await runtime.audit.record("submission_reconciled", {
            "symbol": payload.symbol, "operator_confirmed": True,
        })
        return {"status": "reconciled", "symbol": payload.symbol,
                "protection_maintenance": maintenance,
                "message": "Unknown-order lock cleared after exchange review"}
    return app


app = create_app()
