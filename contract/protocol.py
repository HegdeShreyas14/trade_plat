"""Exchange wire protocol, version 1: the Python side of exchange_protocol.h.

The platform's trading clients use this to talk to an exchange, and tests use it
to play the exchange. The byte layouts must match exchange_protocol.h exactly;
tests/ checks both against the same example bytes. The rules are in README.md.
"""
from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Union

VERSION = 1
PORT = 9000

# Message types
NEW_ORDER, CANCEL, ACK, CANCELLED, FILL, REJECT = 1, 2, 3, 4, 5, 6

# Sides
BUY, SELL = 1, 2

# Reject reasons
INVALID_SIDE, INVALID_PRICE, INVALID_QUANTITY, DUPLICATE_ORDER_ID, UNKNOWN_ORDER = 1, 2, 3, 4, 5

HEADER = struct.Struct("<BBH")  # type, version, length

# Each layout includes the header. `x` is a reserved byte, sent as zero.
_LAYOUTS = {
    NEW_ORDER: struct.Struct("<BBHB3xQqI4x"),  # side, order_id, price, quantity
    CANCEL:    struct.Struct("<BBH4xQ"),       # order_id
    ACK:       struct.Struct("<BBHIQ"),        # leaves, order_id
    CANCELLED: struct.Struct("<BBHIQ"),        # quantity, order_id
    FILL:      struct.Struct("<BBH4xQQqII"),   # order_id, trade_id, price, quantity, leaves
    REJECT:    struct.Struct("<BBHBB2xQ"),     # reason, rejected_type, order_id
}

MESSAGE_LENGTH = {msg_type: layout.size for msg_type, layout in _LAYOUTS.items()}


class ProtocolError(ValueError):
    """The byte stream is not valid protocol: an unknown type, wrong length or version."""


@dataclass(frozen=True)
class NewOrder:
    order_id: int
    side: int
    price: int
    quantity: int


@dataclass(frozen=True)
class Cancel:
    order_id: int


@dataclass(frozen=True)
class Ack:
    order_id: int
    leaves: int


@dataclass(frozen=True)
class Cancelled:
    order_id: int
    quantity: int


@dataclass(frozen=True)
class Fill:
    order_id: int
    trade_id: int
    price: int
    quantity: int
    leaves: int


@dataclass(frozen=True)
class Reject:
    order_id: int
    reason: int
    rejected_type: int


Message = Union[NewOrder, Cancel, Ack, Cancelled, Fill, Reject]


def _header(msg_type: int) -> tuple:
    return (msg_type, VERSION, MESSAGE_LENGTH[msg_type])


def encode(msg: Message) -> bytes:
    """The wire bytes for one message."""
    if isinstance(msg, NewOrder):
        return _LAYOUTS[NEW_ORDER].pack(*_header(NEW_ORDER), msg.side, msg.order_id, msg.price, msg.quantity)
    if isinstance(msg, Cancel):
        return _LAYOUTS[CANCEL].pack(*_header(CANCEL), msg.order_id)
    if isinstance(msg, Ack):
        return _LAYOUTS[ACK].pack(*_header(ACK), msg.leaves, msg.order_id)
    if isinstance(msg, Cancelled):
        return _LAYOUTS[CANCELLED].pack(*_header(CANCELLED), msg.quantity, msg.order_id)
    if isinstance(msg, Fill):
        return _LAYOUTS[FILL].pack(*_header(FILL), msg.order_id, msg.trade_id, msg.price, msg.quantity, msg.leaves)
    if isinstance(msg, Reject):
        return _LAYOUTS[REJECT].pack(*_header(REJECT), msg.reason, msg.rejected_type, msg.order_id)
    raise TypeError(f"not a protocol message: {msg!r}")


def _decode_one(data: bytes) -> Message:
    msg_type = data[0]
    fields = _LAYOUTS[msg_type].unpack(data)[3:]  # drop the header fields
    if msg_type == NEW_ORDER:
        side, order_id, price, quantity = fields
        return NewOrder(order_id, side, price, quantity)
    if msg_type == CANCEL:
        return Cancel(*fields)
    if msg_type == ACK:
        leaves, order_id = fields
        return Ack(order_id, leaves)
    if msg_type == CANCELLED:
        quantity, order_id = fields
        return Cancelled(order_id, quantity)
    if msg_type == FILL:
        return Fill(*fields)
    reason, rejected_type, order_id = fields
    return Reject(order_id, reason, rejected_type)


def read_messages(buffer: bytearray) -> list[Message]:
    """Decode and remove every complete message at the front of `buffer`.

    TCP delivers a byte stream, not messages: one read can hold several messages
    or part of one. Append each read to a bytearray and call this; a trailing
    partial message stays in the buffer for the next call.
    """
    messages = []
    offset = 0
    while len(buffer) - offset >= HEADER.size:
        msg_type, version, length = HEADER.unpack_from(buffer, offset)
        if msg_type not in MESSAGE_LENGTH:
            raise ProtocolError(f"unknown message type {msg_type}")
        if version != VERSION:
            raise ProtocolError(f"message type {msg_type} has version {version}, expected {VERSION}")
        if length != MESSAGE_LENGTH[msg_type]:
            raise ProtocolError(
                f"message type {msg_type} has length {length}, expected {MESSAGE_LENGTH[msg_type]}")
        if len(buffer) - offset < length:
            break
        messages.append(_decode_one(bytes(buffer[offset:offset + length])))
        offset += length
    del buffer[:offset]
    return messages
