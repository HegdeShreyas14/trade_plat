# Design

How the exchange benchmarking platform works, and why it is built this way. Decision records are cited as D-NN and are in [`DECISIONS.md`](DECISIONS.md). For setup and use, see [`README.md`](README.md) and [`pipeline/README.md`](pipeline/README.md).

## 1. The problem

Contestants each write an exchange: a server that accepts limit orders and cancels, matches them by price-time priority, and reports what happened. The platform has to answer two questions about each one, and answer them the same way for everyone:

1. **Is it correct?** Does it match the right orders, at the right prices, in the right order?
2. **How fast is it?** How long does an order wait for its acknowledgement, under a realistic load?

Both are judged from outside. The platform sends orders and reads replies; it never trusts figures an exchange reports about itself (D-25).

## 2. Components

| Component | Language | Role |
|---|---|---|
| `contract/` | C++ header, Python module | The wire protocol. The single definition every other part follows (D-13 to D-17) |
| `reference-exchange/` | C++17 | A simple, single-threaded exchange. It defines correct output, and is starter code (D-19 to D-23) |
| `loadgen/` | C++17 | Sends a fixed workload on a schedule, times each reply, checks each one (D-24 to D-26) |
| `pipeline/` | Python | API, queue and records in Redis, the runner, and the correctness replay (D-32 to D-37) |
| `leaderboard/` | React | Submit, follow status, see the ranking (D-39) |

```text
 browser ── zip ──► API (FastAPI) ──► Redis: record, source, queue
    ▲                                          │ one at a time
    │ polls every few seconds                  ▼
    │                                  runner on the host (calls the docker CLI)
    │              ┌───────────────────────────┼─────────────────────────────┐
    │              ▼                           ▼                             ▼
    │      build container             exchange container             replay / loadgen containers
    │      no network                  loopback only, 2 pinned        join the exchange's loopback;
    │      CMake, make or g++          cores, 1 GiB, read-only,       loadgen on 2 other cores
    │      → ./exchange                unprivileged, no capabilities
    │                                                                        │
    └──────────── status, results, ranking (Redis) ◄──── replay result, JSON report
```

## 3. The protocol

Plain TCP on port 9000, fixed-size little-endian binary messages, each starting with a 4-byte header (type, version, length). Full rules in [`contract/PROTOCOL.md`](contract/PROTOCOL.md).

| Direction | Message | Size | Meaning |
|---|---|---|---|
| client → exchange | NEW_ORDER | 32 | order id, side, price, quantity |
| client → exchange | CANCEL | 16 | order id |
| exchange → client | ACK | 16 | accepted; carries the quantity left after matching |
| exchange → client | FILL | 40 | one side of a trade: trade id, price, quantity, quantity left |
| exchange → client | CANCELLED | 16 | cancelled; carries the quantity that was left |
| exchange → client | REJECT | 16 | refused, with a reason code |

Choices that matter for the rest of the design:

- **Prices are integer ticks** (D-14). No floating-point rounding, so two correct exchanges compute identical prices.
- **The order of replies is fixed** (D-16). For a NEW_ORDER: the ACK first, then the fills in matching order. Reject reasons are checked in a fixed order. So, over a single connection, there is exactly one correct stream of reply bytes. This is what makes the correctness check simple (§6).
- **The ACK carries the quantity left after matching** (D-15). The exchange must finish matching before it can acknowledge, so the measured latency includes matching.
- **Limit orders only; orders outlive their session** (D-17). Market orders and modify were left out to keep the contract small.

## 4. The reference exchange

One thread, one `epoll` loop, no locks (D-19). Being single-threaded makes it deterministic: the same input always gives the same output, which a correctness reference needs.

The order book (D-20):

```cpp
std::map<int64_t, std::list<Order>> bids, asks;                  // price levels, best first; FIFO within a level
std::unordered_map<(session, order id), list iterator> index;    // where each resting order is
```

- Matching takes orders from the front of the best level: O(1) per fill, plus O(log L) to find the level.
- A cancel finds its order through the index and unlinks it from the middle of its list: O(1).
- Order ids are scoped per session (D-21), so two clients may both use id 1. Sessions are numbered from a counter and never reused.

One order sweeping 200,000 resting orders takes 0.06 s.

## 5. Measuring speed: the load generator

**Open loop** (D-25). Each request has a scheduled send time, fixed in advance by the rate (20,000 per second). Latency is measured from that scheduled time to the reply. If the exchange stalls, requests scheduled during the stall count the stall too. A closed-loop client, which waits for each reply before sending the next, would slow down with the exchange and hide the stall. That error is called *coordinated omission*.

The workload is seeded, so every submission receives the same requests: 8 connections; about 30% of orders priced to trade against a slowly moving mid price, the rest resting; roughly one cancel per two to three new orders.

It reports p50, p90, p99, p99.9 and max of order latency and cancel latency, plus its own send lag. The send lag shows whether the load generator kept to its schedule, so its own slowness is never blamed on the exchange.

## 6. Checking correctness

Two layers, because each one catches what the other cannot (D-26, D-29, D-37).

**Replay, over one connection.** `pipeline/replay.py` generates 5,000 seeded requests: orders a few ticks apart, so they queue at the same price, sweep levels and fill in part; cancels of resting, filled and unknown orders; and invalid orders of each kind. The same requests go to a fresh reference exchange and to the fresh submission. Because one connection has exactly one correct reply stream (§3), the submission passes if and only if the bytes are identical. The last request is a cancel of an id never used. Its REJECT is the last reply, so receiving it means every earlier request has been answered. On a difference, the contestant is shown the first reply that differs, what was expected, and the request it answers.

**Consistency, under load.** With many connections, the timing of arrivals decides which orders meet, so there is no single correct output to compare with. The load generator instead checks what must hold in any correct answer: exactly one reply per request, in order; fills that add up and stay within the limit price; each trade reported to both sides, with matching price and quantity; trade ids without gaps.

A planted bug shows each layer is needed. Reversed time priority passes every load check but fails the replay. A crash that only happens with a second connection open passes the replay but fails the load test.

## 7. Running untrusted code

A submission is someone else's program, so it runs in Docker with as little as it needs (D-34, D-35):

| Step | Limits |
|---|---|
| Build | `--network none`; 4 CPUs, 2 GiB, 5 minutes |
| Run | `--network none`, so loopback only; cores 2–3 pinned; 1 GiB without swap; 64 processes; read-only root with a 64 MiB `/tmp`; user 10001; `--cap-drop ALL` |
| Load generator, replay | join the exchange's network namespace (`--network container:<exchange>`), so they reach it at 127.0.0.1:9000 and nothing else can; load generator on cores 4–5 |

The exchange runs in the image it was built in, so dynamically linked programs work. Each check starts the exchange fresh, because resting orders from one run would change the next.

These are container limits, not a virtual machine. They suit a contest between known participants, not arbitrary code from the internet.

## 8. The pipeline

**Intake** (`archive.py`, `api.py`, D-32). The upload must be a zip of at most 1 MiB, 200 files and 10 MiB unpacked, with plain file names, no symbolic links and something to build. Its id is a hash of the contestant and the bytes, so an identical re-upload returns the earlier result. Each contestant may have one unfinished submission.

**Queue** (`store.py`, D-33). Redis holds everything:

| Key | Type | Holds |
|---|---|---|
| `exchange:submission:<id>` | hash | status, times, stage, reason, log, results |
| `exchange:source:<id>` | string | the zip |
| `exchange:queue` | list | ids waiting |
| `exchange:running` | list | the id being run |
| `exchange:active:<contestant>` | string | the contestant's unfinished id |
| `exchange:leaderboard` | sorted set | contestant → p99 (µs) |
| `exchange:latest:<contestant>` | string | the id behind that score |

The runner takes the next id with `BLMOVE` from the queue to the running list in one atomic step. If the runner dies mid-run, the id is still in the running list, and the next runner puts it back on the queue. This is the standard reliable-queue pattern.

**Runner** (`runner.py`, D-33). One process on the host that calls the `docker` command line. A file lock keeps it to one copy, and it runs one submission at a time, so runs never compete for cores. For each submission: build, start, replay, then three load runs, each in a fresh container. Any failure ends the submission with a stage (`build`, `correctness`, `load`, or `platform` for the platform's own faults), a one-line reason and a log.

**Scoring** (D-36). Every run must pass. The score is the lowest p99 order latency of the three runs. Interference from the rest of the machine only ever adds latency, so the fastest run is the fairest estimate: a single run's p99 varied tenfold for the same program, while the best of three stayed within 57–66 µs. The contestant's latest scored submission is ranked, lowest p99 first.

**Leaderboard** (D-39). The page polls the API every 5 seconds for the standings, and every 2 seconds for the status of the contestant's own submission until it finishes. Scores change about once a minute at most, so polling is simpler than a stream and loses nothing.

## 9. Technology

| Layer | Choice | Why |
|---|---|---|
| Exchange, load generator | C++17, POSIX sockets, epoll, Make | The load generator must be faster than what it measures; C++17 builds on any recent compiler (D-24, D-30) |
| Protocol | Fixed-size binary structs over TCP | Cheap to parse, and identical bytes from any correct exchange (D-13) |
| Images | Static binaries on empty images, about 3 MB | Nothing in them but the program (D-27) |
| Contestant builds | Alpine, g++ 13, make, CMake | One image both builds and runs the submission (D-34) |
| Pipeline | Python 3, FastAPI, redis-py, the docker CLI | Each step is a command that can be run by hand (D-33) |
| Store and queue | Redis 7 | Lists for the queue, a hash per record, a sorted set for the ranking |
| Front end | React 18, Vite 5 | |
| Tests | pytest; plain C++ test programs; end-to-end tests over real TCP and Docker | Each suite checked against deliberately planted bugs |

## 10. Measured performance

Loopback, December 2026.

| Measurement | Result |
|---|---|
| Reference exchange round trip, one order in flight | p50 30 µs, p99 43 µs (100,000 orders) |
| Reference exchange under load, 20,000 requests/s | order latency p50 35 µs, p99 68 µs |
| Reference exchange under load, 200,000 requests/s | order latency p50 162 µs, p99 316 µs |
| Reference exchange in the pipeline, 20,000 requests/s | p50 33–36 µs; p99 57–66 µs as the best of three runs, over four evaluations |
| One order sweeping 200,000 resting orders | 0.06 s |
| Load generator keeping to schedule | send lag under 11 µs at p99, up to 200,000 requests/s on 4 threads |
| Image sizes | reference exchange 2.86 MB, load generator 3.26 MB, builder 399 MB |
| Time per submission | about a minute, mostly the three load runs |

## 11. Known limits

- **Isolation is Docker's.** Containers share the host kernel (§7).
- **Correctness over many connections is checked by consistency, not against an answer.** Behaviour only reachable with several sessions, such as fills for an order whose session has closed, is not compared with the reference.
- **One machine, one submission at a time.** Throughput of the platform is about 60 submissions an hour. Scores are comparable only between runs on the same machine.
- **Uploads stay in Redis** until deleted by hand.
- **No accounts.** A contestant is a name typed into the form. Fine among known participants; a public contest would need logins.
