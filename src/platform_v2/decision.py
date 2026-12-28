"""AI decision validation and strategy/AI consensus rules."""
from __future__ import annotations
from decimal import Decimal
from typing import Any, Mapping
from .contracts import AIDecision, StrategyEvidence, TradeAction

class DecisionRejected(ValueError):
    pass

def validate_ai_payload(payload: Mapping[str, Any], model: str) -> AIDecision:
    if not isinstance(payload, Mapping):
        raise DecisionRejected("AI response must be an object")
    try:
        action = TradeAction(str(payload.get("action", "HOLD")).upper())
        confidence = Decimal(str(payload.get("confidence", "0")))
        rationale = str(payload.get("rationale", payload.get("reason", "")))[:1000]
        decision = AIDecision(action=action, confidence=confidence, rationale=rationale,
                              model=model, input_fingerprint=str(payload.get("input_fingerprint", ""))[:128])
        decision.validate()
        return decision
    except (ValueError, TypeError, ArithmeticError) as exc:
        raise DecisionRejected("AI response failed schema validation") from exc

def require_consensus(strategy: StrategyEvidence, ai: AIDecision, *,
                      min_ai_confidence: Decimal, min_strategy_confidence: Decimal) -> TradeAction:
    strategy.validate()
    ai.validate()
    if strategy.action == TradeAction.HOLD or ai.action == TradeAction.HOLD:
        return TradeAction.HOLD
    if ai.action != strategy.action:
        return TradeAction.HOLD
    if ai.confidence < min_ai_confidence or strategy.confidence < min_strategy_confidence:
        return TradeAction.HOLD
    return ai.action
