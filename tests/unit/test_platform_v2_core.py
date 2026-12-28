from datetime import datetime, timezone, timedelta
from decimal import Decimal

from src.platform_v2.contracts import (
    AIDecision, Candle, MarketSnapshot, RiskLimits, StrategyEvidence, TradeAction,
)
from src.platform_v2.decision import DecisionRejected, require_consensus, validate_ai_payload
from src.platform_v2.risk import RiskContext, RiskGate


def fixture_objects():
    now = datetime.now(timezone.utc)
    candle = Candle(
        symbol="BTCUSDT", interval="5m",
        open_time=now - timedelta(minutes=5), close_time=now,
        open=Decimal("100"), high=Decimal("105"), low=Decimal("99"),
        close=Decimal("104"), volume=Decimal("10"), closed=True,
    )
    snapshot = MarketSnapshot(
        symbol="BTCUSDT", observed_at=now, candles={"5m": (candle,)},
        mark_price=Decimal("104"), source="unit-test",
    )
    strategy = StrategyEvidence(TradeAction.LONG, Decimal("0.8"), ("trend",))
    ai = AIDecision(TradeAction.LONG, Decimal("0.9"), "trend confirmed", "test-model")
    context = RiskContext(
        now=now, current_position_notional=Decimal("0"),
        proposed_notional=Decimal("100"), daily_realized_pnl=Decimal("0"),
        leverage=Decimal("2"), open_order_count_last_minute=0,
        trading_enabled=True, user_authorized=True,
        exchange_connected=True, account_reconciled=True,
    )
    limits = RiskLimits(
        max_position_notional=Decimal("500"), max_daily_loss=Decimal("50"),
        max_leverage=Decimal("5"),
    )
    return snapshot, strategy, ai, context, limits


def test_ai_payload_is_validated_and_normalized():
    decision = validate_ai_payload(
        {"action": "long", "confidence": "0.91", "reason": "aligned"},
        "unit-model",
    )
    assert decision.action == TradeAction.LONG
    assert decision.confidence == Decimal("0.91")


def test_ai_payload_rejects_out_of_range_confidence():
    try:
        validate_ai_payload(
            {"action": "LONG", "confidence": "1.5", "reason": "bad"},
            "unit-model",
        )
    except DecisionRejected:
        pass
    else:
        raise AssertionError("Invalid confidence must be rejected")


def test_consensus_requires_matching_actions_and_thresholds():
    _, strategy, ai, _, limits = fixture_objects()
    assert require_consensus(
        strategy, ai,
        min_ai_confidence=limits.min_ai_confidence,
        min_strategy_confidence=limits.min_strategy_confidence,
    ) == TradeAction.LONG
    opposite = AIDecision(TradeAction.SHORT, Decimal("0.99"), "opposite", "unit-model")
    assert require_consensus(
        strategy, opposite,
        min_ai_confidence=limits.min_ai_confidence,
        min_strategy_confidence=limits.min_strategy_confidence,
    ) == TradeAction.HOLD


def test_risk_gate_approves_only_with_all_gates_clear():
    snapshot, strategy, ai, context, limits = fixture_objects()
    result = RiskGate(limits).evaluate(snapshot, strategy, ai, context)
    assert result.approved is True
    assert result.action == TradeAction.LONG
    assert result.allowed_notional == Decimal("100")


def test_risk_gate_rejects_stale_data_and_unreconciled_account():
    snapshot, strategy, ai, context, limits = fixture_objects()
    stale = MarketSnapshot(
        symbol=snapshot.symbol,
        observed_at=context.now - timedelta(seconds=60),
        candles=snapshot.candles, mark_price=snapshot.mark_price, source=snapshot.source,
    )
    gate = RiskGate(limits)
    assert not gate.evaluate(stale, strategy, ai, context).approved
    bad_context = RiskContext(**{**context.__dict__, "account_reconciled": False})
    assert not gate.evaluate(snapshot, strategy, ai, bad_context).approved


def test_risk_gate_disables_scale_in_when_position_is_open():
    snapshot, strategy, ai, context, limits = fixture_objects()
    context = RiskContext(**{**context.__dict__, "current_position_notional": Decimal("450")})
    result = RiskGate(limits).evaluate(snapshot, strategy, ai, context)
    assert not result.approved
    assert "Scale-in is disabled" in result.reason


def test_risk_gate_rejects_non_finite_numeric_context():
    snapshot, strategy, ai, context, limits = fixture_objects()
    bad = RiskContext(**{**context.__dict__, "proposed_notional": Decimal("NaN")})
    result = RiskGate(limits).evaluate(snapshot, strategy, ai, bad)
    assert not result.approved
    assert "non-finite" in result.reason


def test_risk_gate_never_approves_close_as_entry():
    snapshot, strategy, _, context, limits = fixture_objects()
    close = AIDecision(TradeAction.CLOSE, Decimal("0.99"), "exit", "unit-model")
    result = RiskGate(limits).evaluate(snapshot, strategy, close, context)
    assert not result.approved
    assert "exit workflow" in result.reason


def test_risk_gate_rejects_negative_order_count():
    snapshot, strategy, ai, context, limits = fixture_objects()
    bad = RiskContext(**{**context.__dict__, "open_order_count_last_minute": -1})
    assert not RiskGate(limits).evaluate(snapshot, strategy, ai, bad).approved


def test_risk_gate_checks_available_margin_balance():
    snapshot, strategy, ai, context, limits = fixture_objects()
    poor = RiskContext(**{**context.__dict__, "available_balance": Decimal("10")})
    result = RiskGate(limits).evaluate(snapshot, strategy, ai, poor)
    assert not result.approved
    assert "Insufficient available balance" in result.reason



def test_risk_gate_rejects_new_entry_when_existing_position_is_unprotected():
    snapshot, strategy, ai, context, limits = fixture_objects()
    bad = RiskContext(**{
        **context.__dict__,
        "current_position_notional": Decimal("50"),
        "protection_verified": False,
    })
    result = RiskGate(limits).evaluate(snapshot, strategy, ai, bad)
    assert not result.approved
    assert "lacks verified stop-loss/take-profit" in result.reason



def test_risk_gate_blocks_entry_while_exchange_order_is_pending():
    snapshot, strategy, ai, context, limits = fixture_objects()
    pending = RiskContext(**{**context.__dict__, "pending_orders": True})
    result = RiskGate(limits).evaluate(snapshot, strategy, ai, pending)
    assert not result.approved
    assert "exchange order is still pending" in result.reason
