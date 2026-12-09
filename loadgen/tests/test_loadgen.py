"""The load generator end to end, against the reference exchange.

A healthy exchange must pass. To check that a broken one fails, a proxy sits
between the two and damages the exchange's replies in one specific way per
test: drop a fill, move a trade outside its limit, swap two replies, stall, or
go silent.

Run from the repo root with `make -C loadgen test`, which builds both the load
generator and the reference exchange first.
"""
import json
import os
import select
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "contract"))
import protocol as p  # noqa: E402

LOADGEN = Path(os.environ.get("LOADGEN", HERE.parent / "build" / "loadgen"))
EXCHANGE = Path(os.environ.get("REFERENCE_EXCHANGE", ROOT / "reference-exchange" / "build" / "reference-exchange"))

# Small and short, so the Python proxy keeps up.
QUICK = ["--rate", "2000", "--duration", "2", "--warmup", "0.5", "--sessions", "4", "--threads", "2"]


@pytest.fixture
def exchange():
    for binary in (LOADGEN, EXCHANGE):
        if not binary.exists():
            pytest.fail(f"{binary} not built; run `make -C loadgen test`")
    proc = subprocess.Popen([str(EXCHANGE), "--port", "0"], stdout=subprocess.PIPE, text=True)
    ready, _, _ = select.select([proc.stdout], [], [], 5)
    assert ready, "reference exchange did not start"
    port = int(proc.stdout.readline().rsplit(" ", 1)[1])
    yield port
    proc.terminate()
    proc.wait(timeout=5)
    proc.stdout.close()


def run_loadgen(port, *extra, timeout=60):
    result = subprocess.run([str(LOADGEN), "--port", str(port), *QUICK, *extra],
                            capture_output=True, text=True, timeout=timeout)
    report = json.loads(result.stdout) if result.stdout.strip() else None
    return result.returncode, report, result.stderr


class Proxy:
    """Forwards connections to the exchange; `damage` may rewrite its replies.

    damage(conn_state, message) returns the list of messages to pass on in its
    place, or None to hold everything from then on. conn_state is a dict per
    connection; it also records each NEW_ORDER the client sent, by order id.
    """

    def __init__(self, upstream_port, damage=None):
        self.upstream_port = upstream_port
        self.damage = damage or (lambda state, msg: [msg])
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.started = time.monotonic()
        self.connections = 0
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            upstream = socket.create_connection(("127.0.0.1", self.upstream_port))
            for s in (client, upstream):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            state = {"index": self.connections, "orders": {}, "proxy": self}
            self.connections += 1
            threading.Thread(target=self._requests, args=(client, upstream, state), daemon=True).start()
            threading.Thread(target=self._replies, args=(upstream, client, state), daemon=True).start()

    def _requests(self, client, upstream, state):
        buffer = bytearray()
        while chunk := client.recv(65536):
            buffer += chunk
            for msg in p.read_messages(buffer):
                if isinstance(msg, p.NewOrder):
                    state["orders"][msg.order_id] = msg
                upstream.sendall(p.encode(msg))
        upstream.shutdown(socket.SHUT_WR)

    def _replies(self, upstream, client, state):
        buffer = bytearray()
        holding = False
        while chunk := upstream.recv(65536):
            buffer += chunk
            out = []
            for msg in p.read_messages(buffer):
                if holding:
                    continue
                passed = self.damage(state, msg)
                if passed is None:
                    holding = True
                    continue
                out.extend(passed)
            if out:
                client.sendall(b"".join(p.encode(m) for m in out))
        client.close()

    def elapsed(self):
        return time.monotonic() - self.started


def nth(state, kind, n):
    """True the n-th time a message of `kind` passes on this connection."""
    key = f"seen_{kind.__name__}"
    state[key] = state.get(key, 0) + 1
    return state[key] == n


def test_reference_exchange_passes(exchange):
    code, report, stderr = run_loadgen(exchange)
    assert code == 0, stderr
    assert report["passed"] and report["violations"] == {}
    counts = report["counts"]
    assert counts["orders"] > 2000 and counts["cancels"] > 0 and counts["trades"] > 0
    assert counts["fills"] == 2 * counts["trades"]
    assert report["order_latency"]["count"] > 1000
    assert 0 < report["order_latency"]["p50_us"] <= report["order_latency"]["p99_us"]


def test_the_proxy_alone_changes_nothing(exchange):
    proxy = Proxy(exchange)
    code, report, stderr = run_loadgen(proxy.port)
    assert code == 0, stderr
    assert report["passed"]


def test_a_lost_fill_is_caught(exchange):
    def drop(state, msg):
        if state["index"] == 0 and isinstance(msg, p.Fill) and nth(state, p.Fill, 20):
            return []
        return [msg]
    code, report, _ = run_loadgen(Proxy(exchange, drop).port)
    assert code == 1
    assert "trade not reported to exactly two orders" in report["violations"]


def test_a_trade_outside_the_limit_is_caught(exchange):
    def overpay(state, msg):
        if state["index"] == 0 and isinstance(msg, p.Fill) and nth(state, p.Fill, 20):
            order = state["orders"][msg.order_id]
            worse = order.price + 50 if order.side == p.BUY else order.price - 50
            return [p.Fill(msg.order_id, msg.trade_id, worse, msg.quantity, msg.leaves)]
        return [msg]
    code, report, _ = run_loadgen(Proxy(exchange, overpay).port)
    assert code == 1
    assert "trade outside the order's limit" in report["violations"]
    assert "the two sides of a trade disagree" in report["violations"]


def test_replies_out_of_order_are_caught(exchange):
    def swap(state, msg):
        if state["index"] == 0 and isinstance(msg, p.Ack) and not state.get("swapped"):
            if "held" not in state and nth(state, p.Ack, 30):
                state["held"] = msg
                return []
            if "held" in state:
                state["swapped"] = True
                return [msg, state.pop("held")]
        return [msg]
    code, report, _ = run_loadgen(Proxy(exchange, swap).port)
    assert code == 1
    assert "reply out of order" in report["violations"]


def test_a_stall_shows_up_as_latency(exchange):
    # Every connection stops answering for 0.4s, one second in. The exchange
    # itself is fine, so the run passes, but the stall must be in the numbers.
    def stall(state, msg):
        if not state.get("stalled") and state["proxy"].elapsed() > 1.0:
            state["stalled"] = True
            time.sleep(0.4)
        return [msg]
    code, report, stderr = run_loadgen(Proxy(exchange, stall).port)
    assert code == 0, stderr
    assert report["order_latency"]["max_us"] >= 380_000


def test_an_exchange_that_goes_silent_fails_promptly(exchange):
    def silent(state, msg):
        return None if state["proxy"].elapsed() > 1.0 else [msg]
    started = time.monotonic()
    code, report, _ = run_loadgen(Proxy(exchange, silent).port, "--stall-timeout", "1")
    assert code == 1
    assert "exchange stopped answering" in report["violations"]
    assert time.monotonic() - started < 10


def test_unreachable_exchange_exits_2():
    with socket.socket() as s:  # a port nothing listens on
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    result = subprocess.run([str(LOADGEN), "--port", str(port), "--connect-timeout", "0.3"],
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 2
    assert "cannot connect" in result.stderr


@pytest.mark.parametrize("args", [["--rate", "0"], ["--port", "x"], ["--warmup", "5", "--duration", "5"], ["--bogus", "1"]])
def test_bad_arguments_exit_3(args):
    result = subprocess.run([str(LOADGEN), *args], capture_output=True, text=True, timeout=10)
    assert result.returncode == 3
    assert "usage" in result.stderr


def test_json_file_matches_stdout(exchange, tmp_path):
    out = tmp_path / "report.json"
    code, report, _ = run_loadgen(exchange, "--json", str(out))
    assert code == 0
    assert json.loads(out.read_text()) == report
