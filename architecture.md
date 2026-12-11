# Final Architecture - Trading Infrastructure Benchmarking Platform

## Goal

Build a platform capable of:

1. Running exchange implementations.
2. Generating realistic market activity.
3. Measuring correctness and performance.
4. Ranking implementations.
5. Providing a repeatable benchmarking environment.

This is not intended to compete with production exchanges. It is intended to demonstrate strong systems engineering, networking, benchmarking, and infrastructure design.

**Status (December 2026).** Built end to end: contestants submit an exchange, and the platform builds it, checks it against a reference, measures it and ranks it. Each section notes where its design differs from the plan above, and why. [`DESIGN.md`](DESIGN.md) describes the system in detail, and [`DECISIONS.md`](DECISIONS.md) gives the reason for every choice, cited here as D-NN.

---

# High-Level Architecture

```text
                    ┌─────────────────┐
                    │   Leaderboard   │   React page: submit, follow status, standings
                    └────────┬────────┘
                             │  HTTP, polled (D-39)
                             ▼
                    ┌─────────────────┐
                    │ API + Redis     │   pipeline/api.py: records, queue, ranking
                    └────────┬────────┘
                             │  one submission at a time
                             ▼
                    ┌─────────────────┐
                    │ Benchmark Runner│   pipeline/runner.py, on the host: build, check, measure, score
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐        ┌────────────────────┐
                    │   Contestant    │◄──────►│ Correctness replay │  same orders to the reference
                    │   Exchange      │        │ (pipeline/replay)  │  exchange, replies compared
                    └────────▲────────┘        └────────────────────┘
                             │  TCP :9000, contract/PROTOCOL.md
                             │
                    ┌────────┴────────┐
                    │ Load generator  │   loadgen/
                    └─────────────────┘
```

Submissions run one at a time, not side by side. Exchanges running together would compete for the same CPU cores and spoil each other's latency figures.

---

# Exchange Runtime

The exchange is the core component. Contestants write it. The platform's own, `reference-exchange/`, is the correctness reference and the starter code (D-19).

```text
TCP Gateway (epoll, one thread)
      │
      ▼
Matching Engine (same thread)
      │
      ▼
Replies to each client: ACK, FILL, CANCELLED, REJECT
```

One thread does everything, so the same input always gives the same output (D-19). Contestants may use threads, queues or anything else; only their replies and timing are judged.

---

## TCP Gateway

Responsibilities:

* Accept client connections
* Parse orders
* Route orders to exchange
* Send each client its replies

The protocol is binary, not text, and frozen in `contract/` (D-13):

```text
header: type (1 byte), version (1), length (2)

client → exchange   NEW_ORDER (32 bytes)   CANCEL (16)
exchange → client   ACK (16)   CANCELLED (16)   FILL (40)   REJECT (16)
```

Plain TCP on port 9000. The rules are in `contract/PROTOCOL.md`, and the byte layouts in `contract/exchange_protocol.h` (C++) and `contract/protocol.py` (Python). A text format like `BUY 100 105` was dropped: it is slower to parse, and two exchanges could format the same reply differently, which rules out comparing outputs byte for byte.

---

## Matching Engine

Responsibilities:

* Price-time priority
* Limit orders
* Partial fills
* Cancels
* Trade generation: every trade is reported as two FILLs, one to each side, sharing a trade id
* Market orders: **not in protocol version 1** (D-17). Left out to keep the contract small.

Prices are integer ticks, not floating point (D-14).

---

## Order Book

Built as specified here (D-20).

```text
Price Level Map
       │
       ▼
FIFO Order Queue
```

Implementation:

```cpp
std::map<Price, std::list<Order>>   // one per side, best price first
```

plus:

```cpp
unordered_map<(Session, OrderId), Iterator>   // keyed per session (D-21)
```

Benefits:

* Efficient cancellation: O(1)
* Efficient fills: O(1). One order sweeping 200,000 resting orders takes 0.06 s. The original engine's vector-based book, since removed, would have taken about a minute.
* Realistic exchange behavior

Modifying an order is not in the protocol: cancel it and send a new one.

---

## Trade History

Not kept as a separate store. Every trade reaches both sides as FILL messages carrying a trade id, price and quantity, and the load generator checks that each trade id appears exactly twice, with matching price and quantity on both sides.

Correctness is checked from the input instead: the same order sequence goes to the submission and to the reference exchange, and their replies are compared (D-37).

---

# Bot Fleet

Purpose:

Stress-test exchanges.

Built as `loadgen/`, a C++ load generator (D-24). A Python bot fleet would add more latency of its own than a fast exchange's whole round trip.

Instead of separate bot types, each connection sends a seeded mix that covers the same roles:

## Market Maker

Provides liquidity: about 70% of new orders are passive, resting a few ticks from the mid price.

## Noise Bot

Randomized order flow: random side and quantity (1–100). About a fifth of requests cancel a resting order, roughly one cancel for every four new orders.

## Momentum Bot

Covered by the mid price drifting slowly up and down over a 20-second cycle. About 30% of orders are priced to cross it, so they trade.

The load is **open loop** (D-25). Orders go out on a fixed schedule whatever the exchange does, so a slow exchange shows up as latency instead of as fewer orders.

---

# Benchmark Runner

Built, in `pipeline/` (D-32 to D-37).

```text
Upload (checked: size, files, names; id = hash of contestant + contents)
      ↓
Queue (Redis, one run at a time)
      ↓
Build (Docker, no network)
      ↓
Start exchange (loopback only), wait for port 9000
      ↓
Correctness replay vs reference exchange
      ↓
Load test (loadgen), three times
      ↓
Report → status, results and ranking in Redis
```

The runner is one Python process on the host, which calls the `docker` command line, so every step is a command that can be run by hand.

---

# Telemetry

Measured by the client, not reported by the exchange (D-25). An exchange written by a contestant could report any figures it liked.

## Latency

Time from each order's *scheduled* send to its ACK or REJECT:

```text
p50
p90
p99
p99.9
max
```

Cancel latency is measured the same way. The reference exchange in the pipeline, at 20,000 requests/s: p50 33–36 µs; p99 57–66 µs, the best of three runs (D-36).

---

## Throughput

The rate the exchange kept up with, and the counts of orders, cancels, trades and fills.

```text
Requests / Second (orders + cancels)
Trades (count over the run)
```

The workload's rate is fixed, so throughput is a pass condition rather than a score: an exchange that cannot keep up shows it as latency.

---

## Resource Usage

Limited, not measured. Each exchange gets 2 pinned cores and 1 GiB of memory, and fails if it runs out. Usage is not reported or scored.

```text
CPU
Memory
```

---

# Correctness Validator

Two layers.

Replay against the reference exchange (D-37), over one connection:

* Price priority
* Time priority
* Trade consistency: every reply must match the reference, byte for byte

Under load (in `loadgen/`, D-26), over many connections:

* Every request gets exactly one reply, in order
* Fills add up and never exceed the order
* No trade happens outside the order's limit price
* Each trade id is reported to both sides, with no gaps

Any violation:

```text
Benchmark Failure
```

The two are needed together. Reversed time priority passes every check under load, but fails the replay. Faults that need several connections open pass the replay, but fail the load test. A test shows each case.

---

# Submission System

Built (D-32, D-34).

Input:

```text
exchange source archive (C++)
```

Process:

```text
Upload
   ↓
Unzip
   ↓
Build
   ↓
Run Benchmark
```

The build accepts a CMake project, a Makefile, or plain `.cpp` files, and produces one program, `exchange`, that listens on port 9000. Uploads are limited to 1 MiB, 200 files and 10 MiB unpacked. Each contestant may have one submission waiting or running.

---

# Container Runtime

Technology:

Docker

Purpose:

Run contestant exchanges safely.

Each submission receives:

```text
Dedicated Container
```

with:

```text
CPU Limits          2 pinned cores, not shared with the load generator
Memory Limits       1 GiB, no swap; 64 processes
No network access   none during the build; only loopback while running
Read-only root      a small /tmp; unprivileged user; no capabilities
```

Built (D-34, D-35). The load generator and the replay run in containers that join the exchange's loopback, so they are the only things that can reach it. The platform's own programs are static binaries in empty images of about 3 MB (D-27). Submissions run in the image they were built in, so dynamically linked programs work.

---

# Leaderboard

React page (`leaderboard/`), reading the API every few seconds (D-39).

Displays:

* Rank
* Latency: p99 (the score), p50, p99.9, max
* Trades
* Correctness Status: only submissions that pass every check are ranked; a failed one shows its stage, reason and log to the contestant

Contestants also submit from the page and follow their submission's status: queued, building, running, scored or failed.

---

# Advanced Optimizations (Stretch Goals)

These are implemented only after the system works.

## Lock-Free Queue

Not used. The reference exchange has a single thread, so it needs no queue between gateway and matching, and it stays deterministic (D-19). The original engine had one; it was removed with the bot flow (D-38). A contestant may well add one.

```text
Gateway Thread
       │
       ▼
Lock-Free Queue
       │
       ▼
Matching Thread
```

---

## Ring Buffer

Not used. The original engine had one, feeding trade events to Kafka. It was removed with that engine (D-38).

---

## Memory Pool

Not built. The reference exchange allocates for each resting order and each new price level. A pool is the first optimisation its README suggests to contestants.

---

## epoll

Used. The reference exchange and the load generator both use epoll.

Supports:

```text
Many concurrent clients
```

---

# Final Demo Flow

1. Upload exchange implementation: on the leaderboard page, or with `curl`.
2. Platform builds container: with no network.
3. Validator checks correctness: 5,000 requests replayed to the submission and the reference exchange, replies compared byte for byte.
4. Benchmark runner launches the load generator.
5. Exchange processes thousands of orders: about 300,000 orders and cancels per run, three runs.
6. Telemetry records metrics: in the load generator's report.
7. Score generated: the best p99 of the three runs.
8. Leaderboard updates: within 5 seconds.

---

# Technologies

What is actually used, against the original plan.

Core Exchange:

* C++17 (planned: C++23). C++17 keeps the shared protocol header compatible with any recent compiler. Contestants may use any standard their compiler supports (D-30).

Networking:

* POSIX sockets
* epoll: used, not a stretch goal

Protocol:

* Custom fixed-size binary messages over TCP (`contract/`)

Load Generation:

* C++ (`loadgen/`)

Containerization:

* Docker: static binaries on empty images for the platform's programs; builds and exchanges in limited containers with no outside network

Telemetry:

* Measured by the load generator; stored in Redis

Leaderboard:

* React 18, Vite 5

Benchmark Orchestration:

* Python: `pipeline/runner.py` (calling the docker CLI), `pipeline/api.py` (FastAPI) and `pipeline/replay.py`
* Redis: the submission queue, records and ranking

Build System:

* Make for the platform's C++ (planned: CMake). Each component builds and tests with `make` and `make test`.
* Contestants: CMake, Make, or plain `.cpp` files, built with g++ 13 on Alpine

Testing:

* pytest for Python, and end-to-end tests that drive the real programs over TCP and in Docker
* Plain C++ test programs for the order book and the load generator's checks
* Each suite checked against deliberately planted bugs
