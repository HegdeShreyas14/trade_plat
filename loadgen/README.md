# Load generator

Drives an exchange that speaks [`contract/PROTOCOL.md`](../contract/PROTOCOL.md) and measures it from the client side: how fast it answers, and whether its answers make sense. The platform runs it against each submission. You can run it against your own exchange while you work on it.

## Build, run, test

From the repository root:

```bash
make -C loadgen                                    # builds loadgen/build/loadgen
loadgen/build/loadgen --port 9000 --duration 30    # against an exchange on localhost:9000
make -C loadgen test                               # unit and end-to-end tests; needs python3 and pytest
```

In Docker:

```bash
docker build -f loadgen/Dockerfile -t loadgen .
docker run --rm --network host loadgen --port 9000 --duration 30
```

**Point it at a freshly started exchange.** Orders left resting by an earlier run would trade with this one, and the trade-id checks would fail.

| Option | Default | Meaning |
|---|---|---|
| `--host`, `--port` | `127.0.0.1`, `9000` | Where the exchange is |
| `--sessions` | 8 | TCP connections, spread over the threads |
| `--threads` | 2 | Sending threads. Each busy-polls a CPU core |
| `--rate` | 20000 | Requests per second across all sessions, orders and cancels together |
| `--duration` | 30 | Seconds of sending, warmup included |
| `--warmup` | 5 | Seconds at the start that are left out of the latency figures |
| `--connect-timeout` | 10 | How long to keep retrying the first connection |
| `--stall-timeout` | 5 | A request unanswered this long ends the run as a failure |
| `--seed` | 1 | Seeds the workload |
| `--json PATH` | | Also write the report to a file |

Exit status: 0 the run passed, 1 the exchange broke the protocol or stopped answering, 2 it could not be reached, 3 bad arguments.

## What it measures

The run is **open loop**. Requests go out on a fixed schedule no matter how the exchange is doing. Latency is measured from when each request was *scheduled*, not when it was finally written. If the exchange stalls for 100 ms, every request scheduled during the stall waits too, and the figures show it. A sender that waited for each reply before sending the next would instead slow down with the exchange and report the stall as one slow request. That error is called coordinated omission.

The JSON report contains:

- `order_latency`: NEW_ORDER scheduled send to its ACK or REJECT. This is the figure that counts. PROTOCOL.md requires the ACK to carry the quantity left after matching, so matching is inside it.
- `order_service_latency`: the same, but from the actual send. If it is much lower than `order_latency`, the load generator itself fell behind.
- `cancel_latency`: CANCEL scheduled send to CANCELLED or REJECT.
- `send_lag`: how far behind schedule requests went out. It should stay at a few microseconds. If it grows, the load generator is the bottleneck: add threads.
- `measured_rate`, `counts`, and `violations` with a few examples.

The workload sends about one cancel for every two to three new orders. Of the new orders, 30% are priced to cross a slowly moving mid price, so they trade; the rest rest in the book. Quantities run from 1 to 100. Cancels go to each session's oldest resting orders, which also keeps the book from growing without bound.

## What it checks

Every reply is checked as it arrives, using only what one client can know:

- each NEW_ORDER and CANCEL gets exactly one reply, and replies come in the order the requests were sent;
- no FILL arrives before its order's ACK or for more than is left, and every fill's `leaves` adds up;
- no trade is outside the order's limit price;
- a cancel returns exactly what was left, and is refused only once the order has filled;
- no valid order is rejected (every order it sends is valid);
- once all replies are in, no order has more left than its ACK reported, which would mean the incoming order's own fills went missing.

At the end, across all sessions: each trade id is reported to exactly two orders with the same price and quantity, and the ids run 1, 2, 3, … without gaps.

These checks catch an exchange that loses, duplicates or garbles replies under load. They cannot tell whether it matched the *right* orders; that is what the correctness replay is for.

## Capacity

On loopback against the reference exchange, two threads hold 50,000 requests per second, and four threads hold 200,000, with send lag under 11 µs at p99. At 200,000 per second, the single-threaded reference exchange is the slower side: order latency rises to about 160 µs at p50.
