# Exchange protocol, version 1

You are building an exchange for one instrument. It accepts limit orders over TCP, matches them, and reports what happened. The platform connects its own trading clients to your exchange, sends it orders, and measures how quickly and how correctly it answers.

This document gives the rules. [`exchange_protocol.h`](exchange_protocol.h) gives the exact byte layout of every message; include it or copy it into your submission. [`protocol.py`](protocol.py) is the same layout in Python, which the platform's clients use.

## Connection

- Listen for TCP connections on **port 9000**, on all interfaces, within 10 seconds of starting. The platform waits for the port to accept a connection before it sends any orders.
- Many clients connect at the same time. Each TCP connection is a **session**. Order ids belong to the session that chose them, so two sessions may both use order id 1.
- Clients send many orders without waiting for replies. Read continuously.
- Turn on `TCP_NODELAY` on accepted sockets. Without it, the kernel holds back small replies to batch them, which shows up directly in your latency.

## Framing

Every message starts with the same 4-byte header:

| Offset | Size | Field     | Meaning |
|-------:|-----:|-----------|---------|
| 0      | 1    | `type`    | Message type, below |
| 1      | 1    | `version` | Always 1 |
| 2      | 2    | `length`  | Size of the whole message in bytes, header included |

- All integers are little-endian.
- Every message type has one fixed length (`messageLength()` in the header file).
- Fields named `reserved` are sent as zero and ignored on receipt.
- TCP delivers a stream of bytes, not messages. One `recv` can return several messages, or only part of one. Buffer what you read, and handle a message only once all `length` bytes have arrived.
- A message with an unknown type, another version, or the wrong length for its type is malformed. The platform's clients never send one. You may close the connection if you receive one.

## Messages

Prices are whole numbers of **ticks**: an `int64`, with no decimals and no floating point. What a tick is worth doesn't matter to the exchange.

### Client → exchange

**NEW_ORDER** (type 1, 32 bytes): place a limit order.

| Offset | Size | Field      | Meaning |
|-------:|-----:|------------|---------|
| 4      | 1    | `side`     | 1 = buy, 2 = sell |
| 8      | 8    | `order_id` | Chosen by the client |
| 16     | 8    | `price`    | Limit price in ticks (signed) |
| 24     | 4    | `quantity` | Number of units |

**CANCEL** (type 2, 16 bytes): remove what is left of a resting order.

| Offset | Size | Field      | Meaning |
|-------:|-----:|------------|---------|
| 8      | 8    | `order_id` | The order to cancel, from this session |

### Exchange → client

**ACK** (type 3, 16 bytes): the order was valid and has been matched.

| Offset | Size | Field      | Meaning |
|-------:|-----:|------------|---------|
| 4      | 4    | `leaves`   | Quantity left resting in the book after matching; 0 if it filled completely |
| 8      | 8    | `order_id` | The order |

**CANCELLED** (type 4, 16 bytes): the cancel succeeded.

| Offset | Size | Field      | Meaning |
|-------:|-----:|------------|---------|
| 4      | 4    | `quantity` | Quantity removed from the book |
| 8      | 8    | `order_id` | The order |

**FILL** (type 5, 40 bytes): one of this session's orders traded.

| Offset | Size | Field      | Meaning |
|-------:|-----:|------------|---------|
| 8      | 8    | `order_id` | This session's order that traded |
| 16     | 8    | `trade_id` | 1 for the exchange's first trade, then one more for each trade. Both sides of a trade share it |
| 24     | 8    | `price`    | Trade price in ticks |
| 32     | 4    | `quantity` | Quantity traded |
| 36     | 4    | `leaves`   | Quantity of this order still resting after this fill |

**REJECT** (type 6, 16 bytes): a NEW_ORDER or CANCEL was refused. Nothing changed.

| Offset | Size | Field           | Meaning |
|-------:|-----:|-----------------|---------|
| 4      | 1    | `reason`        | Why, below |
| 5      | 1    | `rejected_type` | 1 if a NEW_ORDER was refused, 2 if a CANCEL was |
| 8      | 8    | `order_id`      | As given in the refused message |

| Reason | Name                 | When |
|-------:|----------------------|------|
| 1      | `INVALID_SIDE`       | NEW_ORDER `side` is not 1 or 2 |
| 2      | `INVALID_PRICE`      | NEW_ORDER `price` is 0 or negative |
| 3      | `INVALID_QUANTITY`   | NEW_ORDER `quantity` is 0 |
| 4      | `DUPLICATE_ORDER_ID` | NEW_ORDER uses the id of an order this session still has resting |
| 5      | `UNKNOWN_ORDER`      | CANCEL names no order this session has resting: it never existed, has filled, or was already cancelled |

Check a NEW_ORDER in the order of this table and reject with the first reason that applies. An order with both a bad side and a bad price is rejected as `INVALID_SIDE`.

## Matching rules

1. There is one order book. Every order is a limit order that rests until it fills or is cancelled.
2. **Price-time priority.** An incoming buy trades against the lowest-priced resting sell, as long as that price is at or below the buy's limit. An incoming sell trades against the highest-priced resting buy at or above its limit. Among resting orders at the same price, the one that arrived first trades first.
3. "Arrived first" means the exchange processed it first. Messages from one session are processed in the order they were sent.
4. Every trade happens at the **resting order's price**, not the incoming order's.
5. An incoming order keeps trading until it is filled or nothing left crosses its limit. Whatever is left rests in the book at its limit price.
6. Orders from the same session may trade with each other.
7. A CANCEL removes the whole remaining quantity of the order.
8. When a session disconnects, its resting orders stay in the book and can still trade. Their fills are not delivered anywhere.

## What to send, and in what order

For each **NEW_ORDER**:

- If it is invalid, send one REJECT to its session and nothing else. The book does not change.
- If it is valid, match it, then send:
  1. an ACK to its session, with the quantity left resting;
  2. for each trade, in the order the trades happened: a FILL to the resting order's session, then a FILL to the incoming order's session.

For each **CANCEL**, send one CANCELLED, or one REJECT with reason `UNKNOWN_ORDER`.

Within a session, messages must arrive in the order the exchange produced them. Across sessions there is no ordering to keep.

### Example

Session A has two resting sells: order 1, 10 units at 100, and order 2, 5 units at 101. Session B sends NEW_ORDER id 9: buy 12 at 101. The exchange sends:

| To | Message | Fields |
|----|---------|--------|
| B | ACK  | order 9, leaves 0 |
| A | FILL | order 1, trade 1, price 100, quantity 10, leaves 0 |
| B | FILL | order 9, trade 1, price 100, quantity 10, leaves 2 |
| A | FILL | order 2, trade 2, price 101, quantity 2, leaves 3 |
| B | FILL | order 9, trade 2, price 101, quantity 2, leaves 0 |

Order 2 now rests with 3 units at 101. The first trade is at 100, the resting price, even though B was willing to pay 101.

## What is measured

- **Latency** is the time from a client writing a NEW_ORDER to reading its ACK or REJECT, timed by the client. The ACK reports the quantity left after matching, so it can only be sent once matching is done. Sending it any earlier is a protocol violation.
- **Correctness** is checked by sending a fixed sequence of orders and cancels over a single session, both to your exchange and to the platform's reference exchange. Every message you send back must match the reference's, byte for byte. With one session, the correct output is fully determined by these rules.
- **Throughput and latency under load** are measured with many sessions at once.

## Example bytes

The same messages, byte for byte, as hex. The tests in [`tests/`](tests/) check both `exchange_protocol.h` and `protocol.py` against them.

| Message | Bytes |
|---------|-------|
| NEW_ORDER id 258, buy 25 at 10050 | `01 01 20 00 01 00 00 00 02 01 00 00 00 00 00 00 42 27 00 00 00 00 00 00 19 00 00 00 00 00 00 00` |
| CANCEL id 258 | `02 01 10 00 00 00 00 00 02 01 00 00 00 00 00 00` |
| ACK id 258, leaves 15 | `03 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00` |
| CANCELLED id 258, quantity 15 | `04 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00` |
| FILL id 258, trade 3, 10 at 10040, leaves 15 | `05 01 28 00 00 00 00 00 02 01 00 00 00 00 00 00 03 00 00 00 00 00 00 00 38 27 00 00 00 00 00 00 0a 00 00 00 0f 00 00 00` |
| REJECT id 258, `UNKNOWN_ORDER` on a CANCEL | `06 01 10 00 05 02 00 00 02 01 00 00 00 00 00 00` |

## Versioning

This is version 1, and the header carries the version. Any change to a layout or a rule will come with a new version number.
