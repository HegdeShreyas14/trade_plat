# Final Architecture - Trading Infrastructure Benchmarking Platform

## Goal

Build a platform capable of:

1. Running exchange implementations.
2. Generating realistic market activity.
3. Measuring correctness and performance.
4. Ranking implementations.
5. Providing a repeatable benchmarking environment.

This is not intended to compete with production exchanges. It is intended to demonstrate strong systems engineering, networking, benchmarking, and infrastructure design.

**Status (December 2026).** The repo first drifted into contestants submitting trading *bots*. It is now being brought back to this design, where contestants submit *exchanges*. Each section below gives its status:
- **Built**: done and tested.
- **Planned**: agreed, not built yet.
- **Old flow**: exists only in the bot-submission flow being retired.

The reasons for every choice are in [`DECISIONS.md`](DECISIONS.md), referenced below as D-NN. The detailed design is in [`DESIGN_COMPREHENSIVE.md`](DESIGN_COMPREHENSIVE.md), section 18.

---

# High-Level Architecture

```text
                    ┌─────────────────┐
                    │   Leaderboard   │   exists (React); needs the new metrics
                    └────────┬────────┘
                             │  SSE
                             ▼
                    ┌─────────────────┐
                    │ Scores (Redis)  │   built: records, queue and ranking
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │ Benchmark Runner│   built: build, queue, run, score (pipeline/)
                    └────────┬────────┘
                             │  one submission at a time
                             ▼
                    ┌─────────────────┐        ┌────────────────────┐
                    │   Contestant    │◄──────►│ Correctness replay │  planned (D-29)
                    │   Exchange      │        │ vs reference       │
                    └────────▲────────┘        └────────────────────┘
                             │  TCP :9000, contract/PROTOCOL.md
                             │
                    ┌────────┴────────┐
                    │ Load generator  │   built (loadgen/)
                    └─────────────────┘
```

Submissions run one at a time, not side by side. Exchanges running together would compete for the same CPU cores and spoil each other's latency figures.

---

# Exchange Runtime

The exchange is the core component. The platform's own exchange, `reference-exchange/`, is **Built**. It serves as the correctness reference and as starter code (D-19).

```text
TCP Gateway (epoll, one thread)
      │
      ▼
Matching Engine (same thread)
      │
      ▼
Replies to each client: ACK, FILL, CANCELLED, REJECT
```

One thread does everything, so the same input always gives the same output (D-19). The old engine in `matching-engine/` (**Old flow**) splits this into a gateway thread, a lock-free queue and a matching thread, and publishes trades to Kafka.

---

## TCP Gateway

Responsibilities:

* Accept client connections
* Parse orders
* Route orders to exchange
* Send each client its replies

Protocol: **Built**. Binary, not text, and frozen in `contract/` (D-13):

```text
header: type (1 byte), version (1), length (2)

client → exchange   NEW_ORDER (32 bytes)   CANCEL (16)
exchange → client   ACK (16)   CANCELLED (16)   FILL (40)   REJECT (16)
```

Plain TCP on port 9000. The rules are in `contract/PROTOCOL.md`, and the byte layouts in `contract/exchange_protocol.h` (C++) and `contract/protocol.py` (Python). A text format like `BUY 100 105` was dropped: it is slower to parse, and two exchanges could format the same reply differently, which rules out comparing outputs byte for byte.

---

## Matching Engine

Responsibilities:

* Price-time priority (**Built**)
* Limit orders (**Built**)
* Partial fills (**Built**)
* Cancels (**Built**)
* Trade generation (**Built**): every trade is reported as two FILLs, one to each side, sharing a trade id
* Market orders: **not in protocol version 1** (D-17). Deferred, so the contract stays small.

Prices are integer ticks, not floating point (D-14).

---

## Order Book

**Built**, as specified here (D-20).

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
* Efficient fills: O(1). One order sweeping 200,000 resting orders takes 0.06 s, against about a minute in the old engine's vector-based book.
* Realistic exchange behavior

Modifying an order is not in the protocol: cancel it and send a new one.

---

## Trade History

Not kept as a separate store. Every trade reaches both sides as FILL messages carrying a trade id, price and quantity, and the load generator checks that each trade id appears exactly twice, with matching price and quantity on both sides.

Replay and correctness checks work from the input instead: the same order sequence goes to the submission and to the reference exchange, and their outputs are compared (D-29, **Planned**).

---

# Bot Fleet

Purpose:

Stress-test exchanges.

**Built** as `loadgen/`, a C++ load generator (D-24). The Python bot fleet in `bot-fleet/` is **Old flow**.

Instead of separate bot types, each session sends a seeded mix that covers the same roles:

## Market Maker

Provides liquidity: about 70% of new orders are passive, resting a few ticks from the mid price.

## Noise Bot

Randomized order flow: random side and quantity (1–100). About a fifth of requests cancel a resting order, roughly one cancel for every four new orders.

## Momentum Bot

Covered by the mid price drifting slowly up and down over a 20-second cycle. About 30% of orders are priced to cross it, so they trade.

The load is **open loop** (D-25). Orders go out on a fixed schedule whatever the exchange does, so a slow exchange shows up as latency instead of as fewer orders.

---

# Benchmark Runner

**Built**, in `pipeline/` (D-32 to D-36).

```text
Upload (checked: size, files, names; id = hash of contestant + contents)
      ↓
Queue (Redis, one run at a time)
      ↓
Build (Docker, no network)
      ↓
Start exchange (loopback only), wait for port 9000
      ↓
Correctness replay vs reference exchange   (planned, D-29)
      ↓
Load test (loadgen), three times
      ↓
Report → status, results and ranking in Redis
```

The runner is one Python process on the host, which calls the `docker` command line. The old flow's equivalent is `infra/orchestrator.py`, which runs contestant *bots* in Minikube.

---

# Telemetry

Measured by the client, not reported by the exchange (D-25). An exchange written by a contestant could report any figures it liked.

## Latency

**Built**. Time from each order's *scheduled* send to its ACK or REJECT:

```text
p50
p90
p99
p99.9
max
```

Cancel latency is measured the same way. Reference exchange at 20,000 requests/s: p50 35 µs, p99 68 µs.

---

## Throughput

**Built**. The report gives the request rate achieved, which shows whether the exchange kept up with the target, and the counts of orders, cancels, trades and fills.

```text
Requests / Second (orders + cancels)
Trades (count over the run)
```

---

## Resource Usage

Limited, not measured. Each exchange gets 2 pinned cores and 1 GiB of memory, and is failed if it runs out. Usage is not yet reported or scored.

```text
CPU
Memory
```

---

# Correctness Validator

Two layers.

Under load (**Built**, in `loadgen/`, D-26):

* Every request gets exactly one reply, in order
* Fills add up and never exceed the order
* No trade happens outside the order's limit price
* Each trade id is reported to both sides, with no gaps

Replay against the reference exchange (**Planned**, D-29):

* Price priority
* Time priority
* Trade consistency: every reply must match the reference, byte for byte

Any violation:

```text
Benchmark Failure
```

---

# Submission System

**Built** (D-32, D-34).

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

**Built** (D-34, D-35). The load generator runs in a second container that joins the exchange's loopback, so it is the only thing that can reach the exchange. The platform's own programs are static binaries in empty images of about 3 MB (D-27). Submissions run in the image they were built in, so dynamically linked programs work. Kubernetes manifests in `infra/k8s/` are kept in case the run step moves into a cluster (D-08).

---

# Leaderboard

The React leaderboard exists, with live updates over SSE from FastAPI and Redis, but it currently shows the bot flow's metrics. The exchange ranking is **built** in the API (`/api/v1/exchange/leaderboard`): contestants ranked by the best p99 of three runs of their latest scored submission (D-36).

Displays:

* Rank
* Throughput
* Latency
* Correctness Status

To add to the React page: the exchange ranking, and submission status (queued, building, running, scored, failed). The API already serves both.

---

# Advanced Optimizations (Stretch Goals)

These are implemented only after the system works.

## Lock-Free Queue

Exists in the old engine (**Old flow**). The reference exchange does without one: a single thread needs no queue between gateway and matching, and stays deterministic (D-19). A contestant may well add one.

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

Exists in the old engine (**Old flow**): `SPSCQueue` is a fixed-size, power-of-two ring that hands trade events to the Kafka publisher thread.

---

## Memory Pool

Not built. The reference exchange allocates for each resting order and each new price level. A pool is the first optimisation its README suggests to contestants.

---

## epoll

**Built**. The reference exchange and the load generator both use epoll. The old engine does too.

Supports:

```text
Many concurrent clients
```

---

# Final Demo Flow

1. Upload exchange implementation. (*built: API*)
2. Platform builds container. (*built*)
3. Benchmark runner launches the load generator. (*built*)
4. Exchange processes thousands of orders: about 300,000 orders and cancels per run in the pipeline's default workload. The load generator can sustain 200,000 requests a second.
5. Telemetry records metrics. (*built, in the load generator's report*)
6. Validator checks correctness. (*checks under load built, replay planned*)
7. Score generated. (*built: the best p99 of three runs*)
8. Leaderboard updates. (*built in the API; the React page still shows the bot flow*)

---

# Technologies

What is actually used, against the original plan.

Core Exchange:

* C++17 (planned: C++23). C++17 keeps the shared protocol header compatible with any recent compiler. Contestants may use any standard (D-30).

Networking:

* POSIX sockets
* epoll: used, not a stretch goal

Protocol:

* Custom fixed-size binary messages over TCP (`contract/`)

Load Generation:

* C++ (`loadgen/`). Python would add more latency of its own than the reference exchange's whole round trip (D-24).

Containerization:

* Docker, with static binaries on empty images
* Kubernetes (Minikube): old flow only, for now

Telemetry:

* Python/FastAPI for the API, and Redis for scores
* Kafka: old flow only

Leaderboard:

* React 18, Vite 5

Benchmark Orchestration:

* Python: `pipeline/runner.py`, calling the docker CLI; `infra/orchestrator.py` in the old flow
* Redis: the submission queue, records and ranking

Build System:

* Make for the platform's C++ (planned: CMake). Each component builds and tests with `make` and `make test`.
* Contestants: CMake, Make, or plain `.cpp` files, built with g++ 13 on Alpine

Testing:

* pytest for Python, and the end-to-end tests that drive the real binaries over TCP
* Plain C++ test programs for the order book and the load generator's checks
