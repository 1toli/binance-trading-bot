"""Futures market sockets must be cleared after disconnect."""

import pytest

from src.engines.data_engine import ConnectionState, DataEngine


class _ClosedSocket:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def __aiter__(self):
        return self

    async def __anext__(self):
        raise StopAsyncIteration


@pytest.mark.asyncio
async def test_market_socket_reference_cleared_after_normal_close(monkeypatch):
    engine = DataEngine()
    monkeypatch.setattr(
        "src.engines.data_engine.websockets.connect",
        lambda *args, **kwargs: _ClosedSocket(),
    )

    await engine._connect("market")

    assert engine.ws is None
    assert engine.route_states["market"] == ConnectionState.DISCONNECTED
