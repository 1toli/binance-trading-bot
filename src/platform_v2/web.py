"""Authenticated mobile API for the paper-only V2 runtime."""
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
from .runtime import PaperRuntime, create_paper_runtime

_TOKEN = HTTPBearer(auto_error=False)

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
        app.state.runtime = runtime
        app.state.dashboard_token = dashboard_token
        try:
            yield
        finally:
            await runtime.close()

    app = FastAPI(title="AI Futures Platform V2 - Paper", lifespan=lifespan)

    @app.get("/")
    async def mobile_dashboard() -> FileResponse:
        page = Path(__file__).resolve().parents[2] / "templates" / "mobile_v2" / "index.html"
        return FileResponse(page)

    @app.get("/api/v2/status", dependencies=[Depends(_authorized)])
    async def status(request: Request) -> dict[str, Any]:
        runtime: PaperRuntime = request.app.state.runtime
        account = await runtime.execution.reconcile_account()
        return {"mode": "PAPER", "live_trading": False, "account": account}

    @app.post("/api/v2/evaluate", dependencies=[Depends(_authorized)])
    async def evaluate(payload: EvaluateRequest, request: Request) -> dict[str, Any]:
        runtime: PaperRuntime = request.app.state.runtime
        return await runtime.orchestrator.evaluate_and_execute(
            symbol=payload.symbol, proposed_notional=payload.proposed_notional,
        )

    return app

app = create_app()
