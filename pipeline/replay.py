"""Correctness replay: one fixed sequence of orders, sent to an exchange over one session.

Over a single session the protocol allows exactly one correct stream of replies:
prices are integers, the order of replies is fixed, and so is the order in
which reject reasons are checked (the protocol in README.md). So a submission is
correct on this sequence exactly when its replies match the reference
exchange's, byte for byte.

The pipeline runs this against the reference exchange and against the
submission and compares the two. To do the same on your own machine, start
your exchange and the reference exchange on two ports and run, from the
repository root:

    python3 -m pipeline.replay --port 9000 --against 9001

Start both exchanges fresh for each comparison: resting orders outlive their
session, so a second replay against the same process meets a different book.

Uses only the standard library and contract/protocol.py, so it runs in a
plain Python container.
"""
import argparse
import random
import socket
import sys
import threading
import time

from contract import protocol as p

# Never used by generate(), so a CANCEL for it is always rejected. It is sent
# last: replies come in order, so once its REJECT arrives, every earlier
# request has been answered.
SENTINEL_ID = 2**64 - 1

MID_PRICE = 1000


def generate(seed, count):
    """A seeded list of NEW_ORDERs and CANCELs that exercises every matching rule.

    Prices stay within a few ticks of one another, so orders queue at the same
    price (time priority), cross several levels at once (sweeps) and fill in
    part. Cancels hit resting, filled and never-used orders, and some orders
    are invalid in each way the protocol lists.
    """
    rng = random.Random(seed)
    messages = []
    placed = []        # ids sent so far; some still rest, some have filled
    next_id = 1
    for _ in range(count):
        roll = rng.random()
        if roll < 0.15 and placed:
            messages.append(p.Cancel(rng.choice(placed)))            # resting or already gone
        elif roll < 0.17:
            messages.append(p.Cancel(next_id + 1_000_000))           # never existed
        elif roll < 0.19 and placed:
            reused = rng.choice(placed)                              # duplicate if it still rests
            messages.append(p.NewOrder(reused, rng.choice((p.BUY, p.SELL)), MID_PRICE, rng.randint(1, 20)))
        elif roll < 0.22:
            side, price, quantity = rng.choice((
                (rng.choice((0, 3, 255)), MID_PRICE, 10),            # INVALID_SIDE
                (p.BUY, rng.choice((0, -1, -MID_PRICE)), 10),        # INVALID_PRICE
                (p.SELL, MID_PRICE, 0),                              # INVALID_QUANTITY
                (0, 0, 0),                                           # all three: INVALID_SIDE wins
            ))
            messages.append(p.NewOrder(next_id, side, price, quantity))
            next_id += 1
        else:
            side = rng.choice((p.BUY, p.SELL))
            # Mostly small orders, now and then a large one that sweeps levels.
            quantity = rng.randint(1, 20) if rng.random() < 0.9 else rng.randint(50, 200)
            messages.append(p.NewOrder(next_id, side, MID_PRICE + rng.randint(-5, 5), quantity))
            placed.append(next_id)
            next_id += 1
    return messages


def connect(host, port, timeout):
    """Connects, retrying until `timeout` seconds have passed: the exchange may still be starting."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            sock = socket.create_connection((host, port), timeout=1)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            return sock
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.1)


def run(host, port, messages, connect_timeout=10, reply_timeout=5):
    """Sends the messages and the sentinel cancel; returns every reply byte received.

    Stops when the sentinel's REJECT arrives, when the exchange closes the
    connection or sends something malformed, or after reply_timeout seconds
    without a byte. In each case what was received is returned, and the
    comparison shows what went wrong.
    """
    sock = connect(host, port, connect_timeout)
    payload = b"".join(p.encode(m) for m in messages) + p.encode(p.Cancel(SENTINEL_ID))
    # Send from a thread while reading here: an exchange may stop reading until
    # its replies are read, so sending everything first could deadlock.
    sender = threading.Thread(target=sock.sendall, args=(payload,), daemon=True)
    sender.start()

    received = bytearray()
    pending = bytearray()
    sock.settimeout(reply_timeout)
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            received += chunk
            pending += chunk
            replies = p.read_messages(pending)
            if any(isinstance(r, p.Reject) and r.order_id == SENTINEL_ID for r in replies):
                break
    except (socket.timeout, p.ProtocolError, OSError):
        pass
    finally:
        sock.close()
    return bytes(received)


def decode(data):
    """As many whole messages as `data` holds, and an error message if it stops being valid protocol."""
    buffer = bytearray(data)
    try:
        messages = p.read_messages(buffer)
    except p.ProtocolError as e:
        return [], str(e)
    if buffer:
        return messages, f"{len(buffer)} bytes of an incomplete message at the end"
    return messages, None


def describe(msg):
    return repr(msg).replace("(", " (", 1)


def compare(requests, expected, actual):
    """None if the replies match, otherwise a short account of the first difference."""
    if expected == actual:
        return None
    want, _ = decode(expected)
    got, problem = decode(actual)
    # Find the first reply that differs, and the request it answers: every
    # request's replies start with a message that is not a FILL.
    request_index = -1
    for i, reply in enumerate(want):
        if not isinstance(reply, p.Fill):
            request_index += 1
        if i >= len(got) or got[i] != reply:
            break
    else:
        i = len(want)
    request = requests[request_index] if 0 <= request_index < len(requests) else p.Cancel(SENTINEL_ID)

    lines = [f"Reply {i + 1} of {len(want)} differs from the reference exchange's."]
    if i < len(want):
        lines.append(f"It answers request {request_index + 1}: {describe(request)}")
        lines.append(f"  expected: {describe(want[i])}")
    lines.append(f"  received: {describe(got[i]) if i < len(got) else 'nothing'}")
    if problem:
        lines.append(f"The replies stop being valid protocol at that point: {problem}.")
    elif len(got) != len(want):
        lines.append(f"{len(got)} replies received in all, against {len(want)} expected.")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=p.PORT)
    parser.add_argument("--against", type=int, metavar="PORT",
                        help="a second exchange (the reference) to compare with, on the same host")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--count", type=int, default=5000)
    parser.add_argument("--connect-timeout", type=float, default=10)
    parser.add_argument("--reply-timeout", type=float, default=5)
    args = parser.parse_args(argv)

    requests = generate(args.seed, args.count)
    try:
        actual = run(args.host, args.port, requests, args.connect_timeout, args.reply_timeout)
        if args.against is None:
            sys.stdout.buffer.write(actual)   # the runner compares these bytes itself
            return 0
        expected = run(args.host, args.against, requests, args.connect_timeout, args.reply_timeout)
    except OSError as e:
        print(f"replay: cannot connect: {e}", file=sys.stderr)
        return 2
    difference = compare(requests, expected, actual)
    print(difference or f"The replies match: {len(decode(expected)[0])} replies to {len(requests)} requests.")
    return 1 if difference else 0


if __name__ == "__main__":
    sys.exit(main())
