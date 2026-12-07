"""The Python protocol module must produce the same bytes as exchange_protocol.h.

EXAMPLES is shared, byte for byte, with test_exchange_protocol.cpp and the
examples in PROTOCOL.md: change all three together. Run from the repo root:
    pip install pytest
    pytest contract/tests
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import protocol as p  # noqa: E402

# Order id 258 is 0x0102, so swapped byte order shows up as a different id.
EXAMPLES = [
    (p.NewOrder(order_id=258, side=p.BUY, price=10050, quantity=25),
     "01 01 20 00 01 00 00 00 02 01 00 00 00 00 00 00 42 27 00 00 00 00 00 00 19 00 00 00 00 00 00 00"),
    (p.Cancel(order_id=258),
     "02 01 10 00 00 00 00 00 02 01 00 00 00 00 00 00"),
    (p.Ack(order_id=258, leaves=15),
     "03 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00"),
    (p.Cancelled(order_id=258, quantity=15),
     "04 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00"),
    (p.Fill(order_id=258, trade_id=3, price=10040, quantity=10, leaves=15),
     "05 01 28 00 00 00 00 00 02 01 00 00 00 00 00 00 03 00 00 00 00 00 00 00"
     " 38 27 00 00 00 00 00 00 0a 00 00 00 0f 00 00 00"),
    (p.Reject(order_id=258, reason=p.UNKNOWN_ORDER, rejected_type=p.CANCEL),
     "06 01 10 00 05 02 00 00 02 01 00 00 00 00 00 00"),
]


@pytest.mark.parametrize("message, wire", EXAMPLES, ids=lambda x: type(x).__name__)
def test_encodes_to_the_contract_bytes(message, wire):
    assert p.encode(message) == bytes.fromhex(wire)


@pytest.mark.parametrize("message, wire", EXAMPLES, ids=lambda x: type(x).__name__)
def test_decodes_the_contract_bytes(message, wire):
    buffer = bytearray.fromhex(wire)
    assert p.read_messages(buffer) == [message]
    assert buffer == bytearray()


def test_lengths_match_the_header_file():
    assert p.MESSAGE_LENGTH == {p.NEW_ORDER: 32, p.CANCEL: 16, p.ACK: 16,
                                p.CANCELLED: 16, p.FILL: 40, p.REJECT: 16}


def test_price_is_signed_so_a_negative_price_survives_to_be_rejected():
    # The exchange must see -1 and reject it, not a huge positive number.
    order = p.NewOrder(order_id=1, side=p.SELL, price=-1, quantity=5)
    assert p.read_messages(bytearray(p.encode(order))) == [order]


def test_stream_split_at_every_byte_yields_each_message_once():
    stream = b"".join(bytes.fromhex(wire) for _, wire in EXAMPLES)
    for cut in range(len(stream) + 1):
        buffer = bytearray(stream[:cut])
        got = p.read_messages(buffer)
        buffer += stream[cut:]
        got += p.read_messages(buffer)
        assert got == [message for message, _ in EXAMPLES], f"split at byte {cut}"
        assert buffer == bytearray()


def test_partial_header_waits_for_more_bytes():
    buffer = bytearray(b"\x03\x01")
    assert p.read_messages(buffer) == []
    assert buffer == bytearray(b"\x03\x01")


@pytest.mark.parametrize("raw, problem", [
    ("09 01 10 00", "unknown message type 9"),
    ("03 02 10 00", "version 2"),
    ("03 01 20 00", "length 32"),
])
def test_malformed_headers_are_refused(raw, problem):
    with pytest.raises(p.ProtocolError, match=problem):
        p.read_messages(bytearray.fromhex(raw))
