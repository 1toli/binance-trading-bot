"""AI-powered, read-only USDⓈ-M Futures market analysis endpoint."""
import asyncio
import json
from typing import Any, Dict, List

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from src.api.auth import TokenData, RequireAuth

from src.services.ai_service import ai_service
from src.services.binance_futures_client import binance_futures_client

router = APIRouter(prefix="/ai", tags=["AI Market Analysis"])

@router.get("/trading-status")
async def get_ai_trading_status(user: TokenData = RequireAuth):
    """Expose whether the AI decision path is ready; never exposes credentials."""
    from src.config import settings
    from src.services.runtime_settings import runtime_settings

    ai_ready = bool(ai_service._enabled and ai_service._client is not None)
    demo_credentials_configured = bool(
        (settings.BINANCE_DEMO_API_KEY or settings.BINANCE_API_KEY)
        and (settings.BINANCE_DEMO_API_SECRET or settings.BINANCE_API_SECRET)
    )
    demo_ready = bool(
        ai_ready
        and demo_credentials_configured
        and runtime_settings.trading_enabled
        and not runtime_settings.dry_run
        and settings.BINANCE_TESTNET
    )
    return {
        "ai_enabled": ai_ready,
        "ai_confirmation_gate": True,
        "multi_strategy_ensemble": True,
        "trading_enabled": runtime_settings.trading_enabled,
        "dry_run": runtime_settings.dry_run,
        "environment": "demo" if settings.BINANCE_TESTNET else "live",
        "demo_credentials_configured": demo_credentials_configured,
        "demo_order_path_ready": demo_ready,
        "live_order_path_locked": True,
        "message": (
            "AI strategy confirmation is active; Demo execution is available when trading is enabled and DRY_RUN is false."
            if demo_ready else
            "AI decision path is integrated, but execution is not ready. Check AI_ENABLED, Anthropic credentials, trading switch, DRY_RUN and Demo environment."
        ),
    }


ALLOWED_INTERVALS = {"5m", "15m", "30m", "1h", "4h", "1d"}


class MarketAnalysisRequest(BaseModel):
    symbol: str = Field(default="BTCUSDT")
    interval: str = Field(default="15m")


def _indicators(klines: List[list]) -> Dict[str, Any]:
    candles = klines[:-1] if len(klines) > 1 else klines
    closes = [float(k[4]) for k in candles]
    volumes = [float(k[5]) for k in candles]
    if len(closes) < 55:
        raise ValueError("Not enough closed candles to calculate indicators")

    def sma(values, period):
        return sum(values[-period:]) / period

    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(v, 0.0) for v in changes[-14:]]
    losses = [max(-v, 0.0) for v in changes[-14:]]
    avg_gain = sum(gains) / 14
    avg_loss = sum(losses) / 14
    rsi = 100.0 if avg_loss == 0 else 100 - (100 / (1 + avg_gain / avg_loss))
    avg_volume = sum(volumes[-21:-1]) / 20
    return {
        "last_closed_price": closes[-1],
        "sma_20": sma(closes, 20),
        "sma_50": sma(closes, 50),
        "rsi_14": round(rsi, 2),
        "last_volume": volumes[-1],
        "average_volume_20": round(avg_volume, 4),
        "volume_ratio": round(volumes[-1] / avg_volume, 2) if avg_volume else None,
        "recent_closes": closes[-10:],
    }


@router.post("/market-analysis")
async def analyze_market(request: MarketAnalysisRequest, user: TokenData = RequireAuth):
    """Fetch public Demo-market data and ask Claude for a structured, read-only analysis."""
    symbol = request.symbol.upper()
    interval = request.interval
    if not symbol.isalnum() or not 5 <= len(symbol) <= 20:
        raise HTTPException(status_code=400, detail="Invalid symbol")
    if interval not in ALLOWED_INTERVALS:
        raise HTTPException(status_code=400, detail="Unsupported interval")
    if not ai_service._enabled or ai_service._client is None:
        raise HTTPException(
            status_code=503,
            detail="AI is not enabled. Configure ANTHROPIC_API_KEY and AI_ENABLED=true, then reinitialize AI.",
        )
    if not await ai_service._check_budget(1800):
        raise HTTPException(status_code=429, detail="Daily AI token budget exhausted")

    try:
        candles, ticker = await asyncio.gather(
            binance_futures_client.get_klines(symbol, interval=interval, limit=120),
            binance_futures_client.get_ticker_24h(symbol),
        )
        indicators = _indicators(candles)
        market = {
            "symbol": symbol,
            "interval": interval,
            "ticker_24h": ticker,
            "indicators": indicators,
            "data_note": "Indicators are calculated from closed candles; the latest unfinished candle is excluded.",
        }
        prompt = (
            "Analyze this Binance USDⓈ-M Futures market snapshot in Simplified Chinese. "
            "Do not execute trades and do not claim certainty. Return sections: "
            "市场状态、趋势判断、关键指标、做多条件、做空条件、失效条件、风险提示、结论（做多/做空/观望）。 "
            "If evidence conflicts or is insufficient, choose 观望. "
            "Do not invent support/resistance prices; clearly label any estimates. "
            "This is analysis, not a command to place an order.\n\n"
            + json.dumps(market, ensure_ascii=False, default=str)
        )
        response = await asyncio.to_thread(
            ai_service._client.messages.create,
            model=__import__("src.config", fromlist=["settings"]).settings.AI_MODEL,
            max_tokens=1400,
            system="你是谨慎的加密货币市场分析助手。只根据提供的数据推理，区分事实与推测，优先保护本金。",
            messages=[{"role": "user", "content": prompt}],
        )
        answer = "".join(
            block.text for block in response.content if getattr(block, "type", None) == "text"
        )
        used = response.usage.input_tokens + response.usage.output_tokens
        await ai_service._update_token_usage(used)
        await ai_service._log_usage("market_analysis", response.usage.input_tokens, response.usage.output_tokens)
        return {
            "success": True,
            "symbol": symbol,
            "interval": interval,
            "market_data": market,
            "analysis": answer,
            "tokens_used": used,
            "execution": "disabled_read_only",
        }
    except HTTPException:
        raise
    except Exception as exc:
        from src.logger import logger
        logger.exception("AI market analysis failed")
        raise HTTPException(status_code=502, detail=f"Market analysis failed: {type(exc).__name__}")
