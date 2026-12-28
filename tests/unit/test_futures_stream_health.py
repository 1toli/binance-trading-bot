"""Regression tests for Futures market-stream health reporting."""

from datetime import datetime, timedelta

from src.engines.data_engine import ConnectionState, DataEngine


def test_market_stream_health_reports_fresh_data():
    engine = DataEngine()
    engine.route_states["market"] = ConnectionState.CONNECTED
    engine.ws = object()
    engine._last_market_message_at = datetime.utcnow()

    status = engine.get_status()

    assert status["market_connected"] is True
    assert status["market_data_fresh"] is True


def test_market_stream_health_reports_stale_data():
    engine = DataEngine()
    engine.route_states["market"] = ConnectionState.CONNECTED
    engine.ws = object()
    engine._last_market_message_at = datetime.utcnow() - timedelta(seconds=91)

    status = engine.get_status()

    assert status["market_connected"] is True
    assert status["market_data_fresh"] is False
