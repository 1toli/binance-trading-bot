from datetime import datetime, timedelta, timezone

from src.platform_v2.binance_demo_user_events import DemoUserEventState


def test_order_trade_event_is_normalized_and_duplicate_is_ignored():
    state = DemoUserEventState()
    event = {
        "e": "ORDER_TRADE_UPDATE", "E": 1000, "T": 999,
        "o": {"s": "BTCUSDT", "i": 12, "t": 4, "X": "PARTIALLY_FILLED", "x": "TRADE"},
    }
    result = state.ingest(event)
    assert result["accepted"] is True
    assert result["order_status"] == "PARTIALLY_FILLED"
    assert state.ingest(event)["reason"] == "duplicate_event"
    assert state.order_events == 1
    assert state.duplicate_events == 1


def test_account_event_updates_freshness_and_health():
    state = DemoUserEventState(max_age_seconds=30)
    result = state.ingest({"e": "ACCOUNT_UPDATE", "E": 1000, "T": 999, "a": {"m": "ORDER"}})
    assert result["accepted"] is True
    assert state.healthy()
    assert state.health()["account_events"] == 1


def test_expired_stream_is_never_healthy_again_without_new_state():
    state = DemoUserEventState()
    state.ingest({"e": "ACCOUNT_UPDATE", "E": 1, "T": 1, "a": {}})
    assert state.healthy()
    state.ingest({"e": "listenKeyExpired"})
    assert not state.healthy()
    assert state.health()["stream_expired"] is True
    state.reset_stream()
    assert not state.healthy()
    state.ingest({"e": "ACCOUNT_UPDATE", "E": 2, "T": 2, "a": {}})
    assert state.healthy()


def test_stale_or_invalid_events_do_not_mark_stream_healthy():
    state = DemoUserEventState()
    assert not state.healthy()
    assert state.ingest({"e": "ORDER_TRADE_UPDATE", "o": {}})["accepted"] is False
    assert state.health()["invalid_events"] == 1
