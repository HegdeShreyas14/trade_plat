"""The reference exchange over real TCP, driven with contract/protocol.py.

Each test starts the built binary on a free port. Build it first; from the repo
root, `make -C reference-exchange test` builds and runs everything.
"""
import os
import select
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "contract"))
import protocol as p  # noqa: E402

BINARY = Path(os.environ.get("REFERENCE_EXCHANGE", HERE.parent / "build" / "reference-exchange"))


def start(*args):
    if not BINARY.exists():
        pytest.fail(f"{BINARY} not built; run `make -C reference-exchange`")
    return subprocess.Popen([str(BINARY), *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


@pytest.fixture
def exchange():
    proc = start("--port", "0")
    # The line arrives at once only because the exchange line-buffers stdout.
    ready, _, _ = select.select([proc.stdout], [], [], 5)
    if not ready:
        proc.kill()
        pytest.fail("no 'listening on port' line within 5s: is stdout line-buffered?")
    line = proc.stdout.readline()
    assert "listening on port" in line, f"unexpected first line {line!r}; stderr: {proc.stderr.read()}"
    proc.port = int(line.rsplit(" ", 1)[1])
    yield proc
    if proc.poll() is None:
        proc.terminate()
        proc.wait(timeout=5)
    proc.stdout.close()
    proc.stderr.close()


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.buffer = bytearray()

    def send(self, *messages):
        self.sock.sendall(b"".join(p.encode(m) for m in messages))

    def receive(self, count):
        """Exactly the next `count` messages."""
        messages = p.read_messages(self.buffer)
        while len(messages) < count:
            chunk = self.sock.recv(65536)
            assert chunk, f"connection closed after {len(messages)} of {count} messages"
            self.buffer += chunk
            messages += p.read_messages(self.buffer)
        assert len(messages) == count, f"wanted {count} messages, got {len(messages)}: {messages}"
        return messages

    def finish(self):
        """Stop sending, then everything the exchange still sends before it closes."""
        self.sock.shutdown(socket.SHUT_WR)
        messages = []
        while chunk := self.sock.recv(65536):
            self.buffer += chunk
            messages += p.read_messages(self.buffer)
        assert not self.buffer, "connection closed part-way through a message"
        return messages

    def assert_silent(self, wait=0.2):
        self.sock.settimeout(wait)
        try:
            data = self.sock.recv(65536)
            assert False, f"expected no messages, got {p.read_messages(bytearray(data))}"
        except socket.timeout:
            pass
        finally:
            self.sock.settimeout(5)

    def close(self):
        self.sock.close()


def test_version():
    result = subprocess.run([str(BINARY), "--version"], capture_output=True, text=True, timeout=5)
    assert result.returncode == 0
    assert "protocol version 1" in result.stdout


def test_protocol_worked_example_over_two_sessions(exchange):
    a, b = Client(exchange.port), Client(exchange.port)
    a.send(p.NewOrder(1, p.SELL, 100, 10), p.NewOrder(2, p.SELL, 101, 5))
    assert a.receive(2) == [p.Ack(1, 10), p.Ack(2, 5)]

    b.send(p.NewOrder(9, p.BUY, 101, 12))
    assert b.receive(3) == [
        p.Ack(9, 0),
        p.Fill(order_id=9, trade_id=1, price=100, quantity=10, leaves=2),
        p.Fill(order_id=9, trade_id=2, price=101, quantity=2, leaves=0),
    ]
    assert a.receive(2) == [
        p.Fill(order_id=1, trade_id=1, price=100, quantity=10, leaves=0),
        p.Fill(order_id=2, trade_id=2, price=101, quantity=2, leaves=3),
    ]


def test_message_sent_one_byte_at_a_time(exchange):
    c = Client(exchange.port)
    for byte in p.encode(p.NewOrder(7, p.BUY, 50, 3)):
        c.sock.sendall(bytes([byte]))
        time.sleep(0.002)
    assert c.receive(1) == [p.Ack(7, 3)]
    c.assert_silent()


def test_many_messages_in_one_write_are_answered_in_order(exchange):
    c = Client(exchange.port)
    orders = [p.NewOrder(i, p.BUY, 100 + i % 7, 1) for i in range(1, 10001)]
    c.send(*orders)
    assert c.finish() == [p.Ack(o.order_id, 1) for o in orders]


def test_client_that_reads_late_still_gets_every_reply(exchange):
    # 200,000 acks are about 3 MB, more than the socket buffers hold, so the
    # exchange has to queue them and resume as the client catches up.
    c = Client(exchange.port)
    count = 200_000
    c.send(*(p.NewOrder(i, p.SELL, 1000 + i, 1) for i in range(1, count + 1)))
    time.sleep(0.5)
    # Read with the connection still open: closing our side would make the
    # exchange flush on its own, hiding a failure to resume when we drain.
    replies = c.receive(count)
    assert replies[0] == p.Ack(1, 1) and replies[-1] == p.Ack(count, 1)
    assert all(r.order_id == i for i, r in enumerate(replies, start=1))


def test_invalid_order_and_unknown_cancel_are_rejected(exchange):
    c = Client(exchange.port)
    c.send(p.NewOrder(1, p.BUY, -5, 10), p.Cancel(42))
    assert c.receive(2) == [
        p.Reject(order_id=1, reason=p.INVALID_PRICE, rejected_type=p.NEW_ORDER),
        p.Reject(order_id=42, reason=p.UNKNOWN_ORDER, rejected_type=p.CANCEL),
    ]


def test_cancel_returns_the_remaining_quantity(exchange):
    a, b = Client(exchange.port), Client(exchange.port)
    a.send(p.NewOrder(1, p.SELL, 100, 10))
    a.receive(1)
    b.send(p.NewOrder(1, p.BUY, 100, 4))
    b.receive(2)
    a.receive(1)
    a.send(p.Cancel(1))
    assert a.receive(1) == [p.Cancelled(order_id=1, quantity=6)]


def test_malformed_message_closes_only_that_session(exchange):
    bystander = Client(exchange.port)
    bad = Client(exchange.port)
    bad.sock.sendall(p.encode(p.NewOrder(1, p.BUY, 10, 1)) + bytes.fromhex("09 01 10 00") + bytes(12))
    # The valid order before the bad message is still answered, then the line drops.
    assert bad.finish() == [p.Ack(1, 1)]

    bystander.send(p.NewOrder(1, p.SELL, 10, 1))
    assert bystander.receive(2) == [p.Ack(1, 0), p.Fill(1, 1, 10, 1, 0)]


def test_resting_orders_outlive_their_session_but_its_ids_do_not(exchange):
    a = Client(exchange.port)
    a.send(p.NewOrder(1, p.SELL, 100, 5))
    a.receive(1)
    a.close()
    time.sleep(0.1)

    # The new connection probably gets a's file descriptor back. It must still be
    # a new session: its order 1 is not a duplicate, and a's fills don't reach it.
    c = Client(exchange.port)
    c.send(p.NewOrder(1, p.BUY, 50, 5))
    assert c.receive(1) == [p.Ack(1, 5)]

    b = Client(exchange.port)
    b.send(p.NewOrder(3, p.BUY, 100, 5))
    assert b.receive(2) == [p.Ack(3, 0), p.Fill(3, 1, 100, 5, 0)]
    c.assert_silent()


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_stops_cleanly_on_signal(exchange, sig):
    c = Client(exchange.port)
    c.send(p.NewOrder(1, p.BUY, 100, 5))
    c.receive(1)
    exchange.send_signal(sig)
    assert exchange.wait(timeout=5) == 0
    out = exchange.stdout.read()
    assert "stopped: 1 sessions, 1 messages, 0 trades, 1 orders resting" in out


def test_port_in_use_is_an_error_not_a_silent_hang(exchange):
    second = start("--port", str(exchange.port))
    assert second.wait(timeout=5) == 1
    assert "Address already in use" in second.stderr.read()
    second.stdout.close()
    second.stderr.close()


@pytest.mark.parametrize("args", [["--port"], ["--port", "70000"], ["--port", "x"], ["--bogus"]])
def test_bad_arguments(args):
    result = subprocess.run([str(BINARY), *args], capture_output=True, text=True, timeout=5)
    assert result.returncode == 2
    assert "usage" in result.stderr
