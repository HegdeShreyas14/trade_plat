"""The correctness replay against reference exchanges run on this machine (no Docker)."""
import shutil
import subprocess
import sys
from collections import Counter

import pytest

from conftest import REPO_ROOT
from contract import protocol as p
from pipeline import replay

BINARY = REPO_ROOT / "reference-exchange" / "build" / "reference-exchange"


@pytest.fixture(scope="module")
def reference_binary():
    if shutil.which("make") is None or shutil.which("g++") is None:
        pytest.skip("needs make and g++ to build the reference exchange")
    subprocess.run(["make", "-s", "-C", str(REPO_ROOT / "reference-exchange")], check=True)
    return BINARY


@pytest.fixture
def start(reference_binary):
    """Starts fresh reference exchanges on free ports; returns a function giving each one's port."""
    processes = []

    def launch():
        proc = subprocess.Popen([str(reference_binary), "--port", "0"], stdout=subprocess.PIPE, text=True)
        processes.append(proc)
        return int(proc.stdout.readline().split()[-1])   # "... listening on port N"

    yield launch
    for proc in processes:
        proc.terminate()
        proc.wait()


def test_the_sequence_is_the_same_for_the_same_seed():
    assert replay.generate(1, 500) == replay.generate(1, 500)
    assert replay.generate(1, 500) != replay.generate(2, 500)


def test_the_reference_answers_every_kind_of_request(start):
    requests = replay.generate(1, 5000)
    replies, problem = replay.decode(replay.run("127.0.0.1", start(), requests))
    assert problem is None
    rejects = Counter(r.reason for r in replies if isinstance(r, p.Reject))
    assert set(rejects) == {p.INVALID_SIDE, p.INVALID_PRICE, p.INVALID_QUANTITY,
                            p.DUPLICATE_ORDER_ID, p.UNKNOWN_ORDER}
    fills = [r for r in replies if isinstance(r, p.Fill)]
    assert len(fills) > 1000 and any(f.leaves > 0 for f in fills)       # many trades, partial fills
    assert any(isinstance(r, p.Cancelled) for r in replies)
    # The sentinel's REJECT is last, so every request was answered.
    assert replies[-1] == p.Reject(replay.SENTINEL_ID, p.UNKNOWN_ORDER, p.CANCEL)


def test_two_fresh_reference_exchanges_give_identical_bytes(start):
    requests = replay.generate(7, 3000)
    first = replay.run("127.0.0.1", start(), requests)
    second = replay.run("127.0.0.1", start(), requests)
    assert first == second and replay.compare(requests, first, second) is None


def test_compare_names_the_first_different_reply_and_its_request():
    requests = [p.NewOrder(1, p.SELL, 100, 5), p.NewOrder(2, p.BUY, 100, 5)]
    expected = b"".join(p.encode(m) for m in (
        p.Ack(1, 5), p.Ack(2, 0), p.Fill(1, 1, 100, 5, 0), p.Fill(2, 1, 100, 5, 0)))
    actual = b"".join(p.encode(m) for m in (
        p.Ack(1, 5), p.Ack(2, 0), p.Fill(1, 1, 101, 5, 0), p.Fill(2, 1, 101, 5, 0)))
    text = replay.compare(requests, expected, actual)
    assert text.startswith("Reply 3 of 4 differs")
    assert "request 2: NewOrder (order_id=2" in text
    assert "expected: Fill (order_id=1, trade_id=1, price=100" in text
    assert "received: Fill (order_id=1, trade_id=1, price=101" in text


def test_compare_reports_missing_and_malformed_replies():
    requests = [p.NewOrder(1, p.BUY, 100, 5)]
    expected = p.encode(p.Ack(1, 5))
    assert "received: nothing" in replay.compare(requests, expected, b"")
    assert "stop being valid protocol" in replay.compare(requests, expected, b"\x09\x01\x10\x00" + bytes(12))


def test_command_line_comparison(start):
    command = [sys.executable, "-m", "pipeline.replay", "--count", "1000"]
    same = subprocess.run(command + ["--port", str(start()), "--against", str(start())],
                          cwd=REPO_ROOT, capture_output=True, text=True)
    assert same.returncode == 0 and same.stdout.startswith("The replies match")
    # A reused exchange already holds the first run's resting orders, so it differs.
    reused = start()
    subprocess.run(command + ["--port", str(reused)], cwd=REPO_ROOT, capture_output=True)
    differs = subprocess.run(command + ["--port", str(reused), "--against", str(start())],
                             cwd=REPO_ROOT, capture_output=True, text=True)
    assert differs.returncode == 1 and "differs from the reference" in differs.stdout
