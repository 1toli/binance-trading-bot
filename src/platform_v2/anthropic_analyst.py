"""Anthropic adapter that sends only normalized market features, never secrets."""
from __future__ import annotations
import hashlib
import json
from decimal import Decimal
from typing import Any
import anthropic
from .contracts import AIDecision, MarketSnapshot, StrategyEvidence
from .decision import validate_ai_payload

class AnthropicMarketAnalyst:
    def __init__(self, *, api_key: str, model: str = "claude-sonnet-4-5",
                 client: Any | None = None, max_tokens: int = 500):
        if not api_key and client is None:
            raise ValueError("An Anthropic API key or injected client is required")
        self.model = model
        self.max_tokens = max_tokens
        self.client = client or anthropic.AsyncAnthropic(api_key=api_key)

    async def analyze(self, snapshot: MarketSnapshot,
                      evidence: StrategyEvidence) -> AIDecision:
        snapshot.validate()
        evidence.validate()
        feature_doc = {
            "symbol": snapshot.symbol,
            "mark_price": str(snapshot.mark_price),
            "observed_at": snapshot.observed_at.isoformat(),
            "timeframes": {
                interval: [
                    {"close_time": c.close_time.isoformat(), "close": str(c.close),
                     "high": str(c.high), "low": str(c.low), "volume": str(c.volume)}
                    for c in rows[-30:] if c.closed
                ]
                for interval, rows in snapshot.candles.items()
            },
            "strategy": {"action": evidence.action.value,
                         "confidence": str(evidence.confidence),
                         "rationale": evidence.rationale},
        }
        encoded = json.dumps(feature_doc, sort_keys=True, separators=(",", ":"))
        fingerprint = hashlib.sha256(encoded.encode()).hexdigest()
        response = await self.client.messages.create(
            model=self.model,
            max_tokens=self.max_tokens,
            system=(
                "You are a cautious USDT-margined perpetual futures market analyst. "
                "Return only one JSON object with keys action, confidence, rationale. "
                "action must be LONG, SHORT, or HOLD. confidence must be a decimal "
                "from 0 to 1. Use HOLD when evidence is incomplete, contradictory, "
                "or uncertain. This is analysis only; do not invent account state, "
                "orders, leverage, balances, or claim an order was placed."
            ),
            messages=[{"role": "user", "content": encoded}],
        )
        text_parts = [getattr(block, "text", "") for block in response.content]
        raw = "".join(text_parts).strip()
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            raise ValueError("AI response must be a JSON object")
        payload["input_fingerprint"] = fingerprint
        return validate_ai_payload(payload, self.model)
