"""The sample SDK must stop after its evaluation window so the sandbox pod completes.

It used to loop forever. The pod therefore never reached Succeeded, and every
evaluation ended in wait_for_agent_completion's TimeoutError instead of a result.

Lives here rather than in sample_bot/ because contestants zip that folder up as
their submission. Run from the repo root:
    pip install -r sample_bot/requirements.txt pytest
    pytest infra/tests
"""
import asyncio
import sys
from pathlib import Path

import pytest
import websockets

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sample_bot"))
import sandbox_sdk  # noqa: E402


async def serve_and_run(duration, timeout):
    """Run the harness against a local server; return (finished, frames received)."""
    frames = []

    async def handler(ws):
        async for message in ws:
            frames.append(message)

    async with websockets.serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        sandbox_sdk.GATEWAY_URL = f"ws://127.0.0.1:{port}"
        try:
            await asyncio.wait_for(sandbox_sdk.run_sandbox_harness(duration=duration), timeout)
            return True, frames
        except asyncio.TimeoutError:
            return False, frames


def test_harness_exits_once_the_evaluation_window_ends():
    finished, _ = asyncio.run(serve_and_run(duration=1.5, timeout=10))
    assert finished, "harness kept running past its evaluation window"


def test_orders_sent_inside_the_window_reach_the_exchange(monkeypatch):
    # Force the sample strategy's buy condition so every tick submits an order.
    monkeypatch.setattr(sandbox_sdk.random, "randint",
                        lambda a, b: 148 if (a, b) == (148, 155) else 50000)
    finished, frames = asyncio.run(serve_and_run(duration=2.5, timeout=10))
    assert finished
    assert frames and all(len(f) == 32 for f in frames)


def test_without_a_duration_it_keeps_trading_for_local_use():
    finished, _ = asyncio.run(serve_and_run(duration=0, timeout=1.5))
    assert not finished


@pytest.mark.parametrize("value, expected", [("30", 30.0), ("0", 0.0)])
def test_duration_comes_from_the_environment(monkeypatch, value, expected):
    import importlib
    monkeypatch.setenv("EVALUATION_DURATION_SECONDS", value)
    assert importlib.reload(sandbox_sdk).EVALUATION_DURATION_SECONDS == expected
