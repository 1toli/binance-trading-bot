"""Tests for independent USD-M Futures WebSocket route health."""

from src.engines.data_engine import ConnectionState, DataEngine


def test_market_health_is_independent_from_public_depth_route():
    engine = DataEngine()
    engine.route_states["public"] = ConnectionState.CONNECTED
    engine.depth_ws = object()

    status = engine.get_status()

    assert status["market_connected"] is False
    assert status["public_connected"] is True

    engine.route_states["market"] = ConnectionState.CONNECTED
    engine.ws = object()
    status = engine.get_status()

    assert status["market_connected"] is True
    assert status["public_connected"] is True


def test_stopped_engine_reports_all_routes_disconnected():
    engine = DataEngine()
    engine.route_states["market"] = ConnectionState.CONNECTED
    engine.route_states["public"] = ConnectionState.CONNECTED

    for route in engine.route_states:
        engine.route_states[route] = ConnectionState.DISCONNECTED

    status = engine.get_status()
    assert status["market_state"] == "disconnected"
    assert status["public_state"] == "disconnected"
