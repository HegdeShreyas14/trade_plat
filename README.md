# Exchange Benchmarking Platform

A contest platform for exchange implementations. Contestants write a stock exchange in C++: a server that takes orders over TCP, matches them by price-time priority, and reports acknowledgements and trades. The platform builds each submission, checks that it matches correctly, measures how fast it answers under load, and ranks it on a leaderboard.

```text
 leaderboard page ──► API ──► Redis queue ──► runner (on the host, one submission at a time)
   (React)          (FastAPI)                   │
       ▲                                        ├─ build        in Docker, no network
       │                                        ├─ correctness  5,000 requests, replies compared with the reference exchange
       │                                        ├─ load         load generator, 20,000 requests/s for 15 s, three times
       └──── ranking by p99 latency ◄───────────┴─ score        the best p99 of the three runs
```

**Built with** C++17 (POSIX sockets, epoll), Python (FastAPI), Redis, Docker and React.

| Folder | What it is |
|---|---|
| `contract/` | The protocol's byte layouts: `exchange_protocol.h` for C++, `protocol.py` for Python, and tests that check both against the same bytes |
| `reference-exchange/` | The platform's own exchange. It defines correct behaviour, and contestants may start from it |
| `loadgen/` | The load generator. It sends orders on a fixed schedule, times every reply and checks each one |
| `pipeline/` | Python: the API, the Redis queue, the runner that builds and measures submissions, and the correctness replay |
| `leaderboard/` | The React page: submit an exchange, follow its status, see the standings |

**Contents:** [Running the platform](#running-the-platform) · [The exchange protocol](#the-exchange-protocol) · [Submitting an exchange](#submitting-an-exchange) · [How it works](#how-it-works) · [Components](#components) · [Tests](#tests) · [Limits](#limits)

---

## Running the platform

Needs Linux, Docker with Compose, and Python 3.11 or later.

```bash
docker compose up -d                       # Redis, the API on :8000, the leaderboard on :5173
pip install -r pipeline/requirements.txt
python3 -m pipeline.runner                 # builds its images the first time, then waits for submissions
```

Open http://localhost:5173. The runner runs on the host rather than in Compose because it starts Docker containers itself. If port 6379 is already taken, set `REDIS_HOST_PORT` before `docker compose up`, and pass the same port to the runner with `--redis redis://localhost:PORT/0`.

On start, the runner builds its images (builder, load generator, reference exchange) and fetches `python:3.12-slim` for the replay, which takes a few minutes the first time. It removes containers a previous runner left behind, and puts a submission that was mid-run back at the front of the queue. Only one runner may run at a time. Stop it with Ctrl-C: the current run's containers are removed, and that submission runs again on the next start.

`python3 -m pipeline.runner --help` lists the settings. The cores for the exchange (`--exchange-cpus 2,3`) and the load generator (`--loadgen-cpus 4,5`) must exist and must not overlap. Measurements are steadier on a quiet machine with the CPU frequency governor set to `performance`.

### API

```bash
curl -F contestant_id=alice -F file=@my-exchange.zip http://localhost:8000/api/v1/submissions   # submit
curl http://localhost:8000/api/v1/submissions/<id>                                              # status
curl http://localhost:8000/api/v1/leaderboard                                                   # ranking
```

| Endpoint | Method | What it does |
|---|---|---|
| `/api/v1/submissions` | `POST` | Multipart form with `contestant_id` and `file`. 202 with the new record; 200 with the earlier one for an identical upload; 400 with the reason if the upload is refused; 413 over 1 MiB; 409 while the contestant's previous submission is unfinished |
| `/api/v1/submissions/{id}` | `GET` | Status, `queue_position` while waiting, then results or the stage and reason it failed |
| `/api/v1/leaderboard` | `GET` | Each contestant's latest scored submission, ranked by p99 latency |

---

## The exchange protocol

Version 1. You are building an exchange for one instrument. It accepts limit orders over TCP, matches them, and reports what happened. `contract/exchange_protocol.h` gives the exact byte layout of every message; include it or copy it into your submission. `contract/protocol.py` is the same layout in Python.

### Connection

- Listen for TCP connections on **port 9000**, on all interfaces, within 10 seconds of starting.
- Many clients connect at the same time. Each TCP connection is a **session**. Order ids belong to the session that chose them, so two sessions may both use order id 1.
- Clients send many orders without waiting for replies. Read continuously.
- Turn on `TCP_NODELAY` on accepted sockets. Without it, the kernel holds back small replies to batch them, which shows up directly in your latency.

### Framing

Every message starts with the same 4-byte header:

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 0 | 1 | `type` | Message type, below |
| 1 | 1 | `version` | Always 1 |
| 2 | 2 | `length` | Size of the whole message in bytes, header included |

- All integers are little-endian.
- Every message type has one fixed length (`messageLength()` in the header file).
- Fields named `reserved` are sent as zero and ignored on receipt.
- TCP delivers a stream of bytes, not messages. One `recv` can return several messages, or only part of one. Buffer what you read, and handle a message only once all `length` bytes have arrived.
- A message with an unknown type, another version, or the wrong length for its type is malformed. The platform's clients never send one. You may close the connection if you receive one.

### Messages

Prices are whole numbers of **ticks**: an `int64`, with no decimals and no floating point.

**Client → exchange**

**NEW_ORDER** (type 1, 32 bytes): place a limit order.

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 4 | 1 | `side` | 1 = buy, 2 = sell |
| 8 | 8 | `order_id` | Chosen by the client |
| 16 | 8 | `price` | Limit price in ticks (signed) |
| 24 | 4 | `quantity` | Number of units |

**CANCEL** (type 2, 16 bytes): remove what is left of a resting order.

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 8 | 8 | `order_id` | The order to cancel, from this session |

**Exchange → client**

**ACK** (type 3, 16 bytes): the order was valid and has been matched.

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 4 | 4 | `leaves` | Quantity left resting in the book after matching; 0 if it filled completely |
| 8 | 8 | `order_id` | The order |

**CANCELLED** (type 4, 16 bytes): the cancel succeeded.

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 4 | 4 | `quantity` | Quantity removed from the book |
| 8 | 8 | `order_id` | The order |

**FILL** (type 5, 40 bytes): one of this session's orders traded.

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 8 | 8 | `order_id` | This session's order that traded |
| 16 | 8 | `trade_id` | 1 for the exchange's first trade, then one more for each trade. Both sides of a trade share it |
| 24 | 8 | `price` | Trade price in ticks |
| 32 | 4 | `quantity` | Quantity traded |
| 36 | 4 | `leaves` | Quantity of this order still resting after this fill |

**REJECT** (type 6, 16 bytes): a NEW_ORDER or CANCEL was refused. Nothing changed.

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 4 | 1 | `reason` | Why, below |
| 5 | 1 | `rejected_type` | 1 if a NEW_ORDER was refused, 2 if a CANCEL was |
| 8 | 8 | `order_id` | As given in the refused message |

| Reason | Name | When |
|---:|---|---|
| 1 | `INVALID_SIDE` | NEW_ORDER `side` is not 1 or 2 |
| 2 | `INVALID_PRICE` | NEW_ORDER `price` is 0 or negative |
| 3 | `INVALID_QUANTITY` | NEW_ORDER `quantity` is 0 |
| 4 | `DUPLICATE_ORDER_ID` | NEW_ORDER uses the id of an order this session still has resting |
| 5 | `UNKNOWN_ORDER` | CANCEL names no order this session has resting: it never existed, has filled, or was already cancelled |

Check a NEW_ORDER in the order of this table and reject with the first reason that applies. An order with both a bad side and a bad price is rejected as `INVALID_SIDE`.

### Matching rules

1. There is one order book. Every order is a limit order that rests until it fills or is cancelled.
2. **Price-time priority.** An incoming buy trades against the lowest-priced resting sell, as long as that price is at or below the buy's limit. An incoming sell trades against the highest-priced resting buy at or above its limit. Among resting orders at the same price, the one that arrived first trades first.
3. "Arrived first" means the exchange processed it first. Messages from one session are processed in the order they were sent.
4. Every trade happens at the **resting order's price**, not the incoming order's.
5. An incoming order keeps trading until it is filled or nothing left crosses its limit. Whatever is left rests in the book at its limit price.
6. Orders from the same session may trade with each other.
7. A CANCEL removes the whole remaining quantity of the order.
8. When a session disconnects, its resting orders stay in the book and can still trade. Their fills are not delivered anywhere.

### What to send, and in what order

For each **NEW_ORDER**:

- If it is invalid, send one REJECT to its session and nothing else. The book does not change.
- If it is valid, match it, then send:
  1. an ACK to its session, with the quantity left resting;
  2. for each trade, in the order the trades happened: a FILL to the resting order's session, then a FILL to the incoming order's session.

For each **CANCEL**, send one CANCELLED, or one REJECT with reason `UNKNOWN_ORDER`.

Within a session, messages must arrive in the order the exchange produced them. Across sessions there is no ordering to keep.

**Example.** Session A has two resting sells: order 1, 10 units at 100, and order 2, 5 units at 101. Session B sends NEW_ORDER id 9: buy 12 at 101. The exchange sends:

| To | Message | Fields |
|---|---|---|
| B | ACK | order 9, leaves 0 |
| A | FILL | order 1, trade 1, price 100, quantity 10, leaves 0 |
| B | FILL | order 9, trade 1, price 100, quantity 10, leaves 2 |
| A | FILL | order 2, trade 2, price 101, quantity 2, leaves 3 |
| B | FILL | order 9, trade 2, price 101, quantity 2, leaves 0 |

Order 2 now rests with 3 units at 101. The first trade is at 100, the resting price, even though B was willing to pay 101.

### Example bytes

The tests in `contract/tests/` check both `exchange_protocol.h` and `protocol.py` against these.

| Message | Bytes (hex) |
|---|---|
| NEW_ORDER id 258, buy 25 at 10050 | `01 01 20 00 01 00 00 00 02 01 00 00 00 00 00 00 42 27 00 00 00 00 00 00 19 00 00 00 00 00 00 00` |
| CANCEL id 258 | `02 01 10 00 00 00 00 00 02 01 00 00 00 00 00 00` |
| ACK id 258, leaves 15 | `03 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00` |
| CANCELLED id 258, quantity 15 | `04 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00` |
| FILL id 258, trade 3, 10 at 10040, leaves 15 | `05 01 28 00 00 00 00 00 02 01 00 00 00 00 00 00 03 00 00 00 00 00 00 00 38 27 00 00 00 00 00 00 0a 00 00 00 0f 00 00 00` |
| REJECT id 258, `UNKNOWN_ORDER` on a CANCEL | `06 01 10 00 05 02 00 00 02 01 00 00 00 00 00 00` |

The header carries the version. Any change to a layout or a rule will come with a new version number.

---

## Submitting an exchange

### What to upload

A `.zip` of your source, at most 1 MiB as uploaded, 200 files and 10 MiB unpacked. File and folder names use only letters, digits, `.`, `_` and `-`; no symbolic links and no encrypted entries. If everything is inside one folder, as happens when you zip a folder, that folder is ignored.

The build is chosen by what is at the top of the archive:

| You provide | The pipeline runs | Your program must end up at |
|---|---|---|
| `CMakeLists.txt` | `cmake -DCMAKE_BUILD_TYPE=Release`, then `cmake --build` | a target named `exchange` |
| `Makefile` | `make -j4` | `./exchange` |
| neither | `g++ -std=c++20 -O2 -pthread` on every `.cpp` and `.cc` file | (done for you) |

The compiler is g++ 13 on Alpine Linux 3.19, with CMake and make installed. `exchange_protocol.h` is on the include path. The build has **no network access**, so include every dependency, and it must finish within 5 minutes and 2 GiB of memory.

### How it runs

Your program is started with no arguments. It gets 2 CPU cores of its own, 1 GiB of memory with no swap, at most 64 processes or threads, no network apart from loopback, a read-only filesystem apart from a 64 MiB `/tmp`, an unprivileged user and no Linux capabilities. It is started afresh for each check:

1. **Correctness.** One connection sends a fixed sequence of 5,000 orders and cancels: orders a few ticks apart that queue at the same price, sweep several levels and fill in part; cancels of resting, filled and unknown orders; invalid orders of every kind. Your replies must match the reference exchange's byte for byte. If they don't, the log shows the first reply that differs, what was expected, and the request it answers.
2. **Load.** The load generator sends the same seeded workload to every submission: 20,000 orders and cancels a second over 8 connections for 15 seconds, the first 3 of them warmup. This happens **three times**.

A submission takes about a minute.

### Scoring

- A submission **fails** if its replies to the correctness sequence differ from the reference's, if a reply breaks the protocol in any load run, or if it exits, runs out of memory or never accepts a connection.
- A submission that passes is **scored** by its p99 order latency: from when each order was scheduled to be sent until its ACK or REJECT. Lower is better. The best of the three runs counts, and all three are shown.
- Your **latest** scored submission is the one ranked. You may have one submission waiting or running at a time.
- Uploading exactly the same archive again returns the earlier result, unless it failed through the platform's fault.

A submission moves `queued` → `building` → `running` → `scored` or `failed`. A failed one has a `stage` (`build`, `correctness`, `load`, or `platform` for the platform's own faults), a one-line `reason`, and a `log`.

### Checking your exchange before you submit

```bash
make -C reference-exchange && reference-exchange/build/reference-exchange --port 9001 &
./your-exchange &                                       # on port 9000
python3 -m pipeline.replay --port 9000 --against 9001   # correctness, from the repository root

# restart your exchange, then
make -C loadgen && loadgen/build/loadgen --port 9000 --duration 15
```

Restart both exchanges before each run: resting orders outlive their session, so a second run meets a different book.

---

## How it works

**Measuring from outside.** The platform never trusts figures an exchange reports about itself. All timing is done by the load generator, the client.

**Open-loop load.** Every request has a send time fixed in advance by the rate, and latency is measured from that scheduled time to the reply. If the exchange stalls, every request scheduled during the stall counts the stall. A client that waited for each reply before sending the next would slow down with the exchange and hide the stall; that error is called coordinated omission. The load generator also reports its own send lag, so its slowness is never blamed on the exchange.

**Two correctness checks.** Over one connection the rules above allow exactly one correct stream of reply bytes: prices are integers, and the order of replies and of reject reasons is fixed. So the replay simply compares bytes with the reference exchange. Its last request cancels an id never used; that REJECT is the last reply, so receiving it means every request was answered. With many connections, arrival timing decides which orders meet, so there is no single right answer. Instead, the load generator checks what any correct answer must satisfy: one reply per request, in order; fills that add up and respect the limit price; each trade reported to both sides with the same price and quantity; trade ids without gaps. Tests show each check is needed: reversed time priority passes every load check but fails the replay, and a crash that needs two connections passes the replay but fails the load test.

**Reference exchange.** One thread and one `epoll` loop, so the same input always gives the same output. The book is a `std::map` of price levels per side, each a FIFO `std::list`, plus a hash map from (session, order id) to the order's list position. Fills and cancels are O(1); one order sweeping 200,000 resting orders takes 0.06 s.

**Isolation.** Builds run with `--network none`. The exchange runs with `--network none` too, so it has only loopback. The replay and load-generator containers join its network namespace (`--network container:<exchange>`), so they reach it at 127.0.0.1:9000 and nothing else can. The exchange and the load generator are pinned to separate cores. The platform's own programs are static binaries in empty images of about 3 MB.

**Queue.** Redis holds the records (a hash each), the uploads, the queue (a list) and the ranking (a sorted set). The runner takes the next submission with `BLMOVE`, which moves its id from the queue to a running list in one step, so a runner that dies mid-run loses nothing: the next one puts the id back. Submissions run one at a time so they never compete for cores.

**Scoring by the best of three.** Interference from the rest of the machine only ever adds latency, so the fastest run is the fairest measure. For the same program, a single run's p99 varied tenfold, while the best of three stayed within 57–66 µs.

**Leaderboard.** The page asks the API for the standings every 5 seconds, and for the status of your own submission every 2 seconds until it finishes. Scores change about once a minute at most, so this is simpler than a stream and loses nothing.

### Measured performance

Loopback, December 2026.

| Measurement | Result |
|---|---|
| Reference exchange round trip, one order in flight | p50 30 µs, p99 43 µs (100,000 orders) |
| Reference exchange under load, 20,000 requests/s | order latency p50 35 µs, p99 68 µs |
| Reference exchange under load, 200,000 requests/s | order latency p50 162 µs, p99 316 µs |
| Reference exchange in the pipeline | p99 57–66 µs as the best of three runs, over four evaluations |
| Load generator keeping to schedule | send lag under 11 µs at p99, up to 200,000 requests/s on 4 threads |
| Image sizes | reference exchange 2.86 MB, load generator 3.26 MB, builder 399 MB |

---

## Components

### Reference exchange

```bash
make -C reference-exchange                     # builds reference-exchange/build/reference-exchange
reference-exchange/build/reference-exchange    # port 9000; --port N to change, 0 for any free port
```

It prints `listening on port N` once it accepts connections, and exits 0 on SIGTERM or SIGINT. `OrderBook.cpp` does the matching with no I/O; `Server.cpp` is the epoll loop. Where the protocol leaves a choice, it disconnects a client that sends a malformed message (after answering its earlier ones), disconnects a client that leaves more than 64 MiB of replies unread, and when a client shuts down its sending side, sends everything still owed and then closes.

Places a faster exchange might start: `std::map` and `std::list` allocate for every new price level and order, where a pool or price-indexed arrays would not; busy-polling instead of sleeping in `epoll_wait` saves the wake-up cost at the price of a core; replies could be built in place instead of copied.

### Load generator

```bash
make -C loadgen
loadgen/build/loadgen --port 9000 --duration 30 --json report.json
```

| Option | Default | Meaning |
|---|---|---|
| `--host`, `--port` | `127.0.0.1`, `9000` | Where the exchange is |
| `--sessions` | 8 | TCP connections, spread over the threads |
| `--threads` | 2 | Sending threads. Each busy-polls a core |
| `--rate` | 20000 | Requests per second, orders and cancels together |
| `--duration` | 30 | Seconds of sending, warmup included |
| `--warmup` | 5 | Seconds left out of the latency figures |
| `--seed` | 1 | Seeds the workload |

Exit status: 0 passed, 1 the exchange broke the protocol or stopped answering, 2 it could not be reached, 3 bad arguments. The report gives order latency (from the scheduled send), the same from the actual send, cancel latency, send lag, the rate achieved, counts, and any violations with examples. About 30% of new orders are priced to cross a slowly moving mid price, so they trade; the rest rest. There is roughly one cancel per two to three new orders.

### Leaderboard page

```bash
cd leaderboard && npm install && VITE_API_URL=http://localhost:8000 npm run dev
```

---

## Tests

```bash
pip install -r pipeline/requirements.txt httpx pytest
pytest contract/tests pipeline/tests
make -C reference-exchange test
make -C loadgen test
```

Some pipeline tests need `redis-server`, `g++` or Docker, and are skipped without them. The Docker tests do a real build and run for each way a submission can pass or fail, and take about two minutes.

## Limits

- **Isolation is Docker's, not a virtual machine's.** Submissions share the host's kernel. This suits a contest among known participants, not arbitrary code from the internet.
- **No accounts.** A contestant is a name typed into the form.
- **Close scores are partly noise.** The same program has scored 43.2 and 43.9 µs on consecutive evaluations, so scores within about a microsecond of each other are effectively tied. Scores are comparable only between runs on the same machine.
- **Correctness over many connections is checked by consistency, not against an answer.** Behaviour only reachable with several sessions is not compared with the reference.
- **Uploads stay in Redis** until deleted by hand.
