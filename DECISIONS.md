# Design Decisions

Why the platform is built the way it is, and what each choice led to. Each record gives the situation, what was decided, what else was considered, and the consequences, good and bad, with measurements where there are any.

Read this before changing one of these choices. Several of them only make sense together: for example, integer prices, a fixed reply order and per-session ids are what make byte-for-byte correctness checking possible.

**Status values**
- *Accepted*: in force.
- *Superseded*: replaced by the record named.
- *Retired*: the code it describes has been removed (D-38). It stays in git history.
- *Proposed*: agreed direction, not built yet.
- *Not implemented*: recorded once, never built.

**Adding a record:** append it with the next number, and never renumber. When a decision changes, add a new record and mark the old one *Superseded by D-NN* rather than editing it, so the history stays readable.

Records D-01 to D-11 describe the original platform, where contestants submitted trading bots; that flow has been removed (D-38). D-12 onwards describe the rework, where contestants submit the exchange. Their rationale is taken from the earlier DESIGN.md and DESIGN_COMPREHENSIVE.md (replaced under D-38; both remain in the git history), and their consequences are what a review of the code found in December 2026.

## Index

| # | Decision | Status |
|---|---|---|
| D-01 | C++ for the matching engine | Retired with the old engine (D-38); C++ carries on in D-19 and D-24 |
| D-02 | WebSocket between bots and engine | Superseded by D-13; retired |
| D-03 | Gateway thread, lock-free queue, pinned matching thread | Superseded by D-19; retired |
| D-04 | `std::map<double, std::vector<Order>>` order book | Superseded by D-20; retired |
| D-05 | Kafka between the engine and the scorer | Superseded by D-25 and D-29; retired |
| D-06 | Score on latency the engine reports about itself | Superseded by D-25; retired |
| D-07 | Redis, FastAPI and Server-Sent Events for the leaderboard | Redis and FastAPI accepted; the stream superseded by D-39 |
| D-08 | Kubernetes (Minikube) sandbox for contestant code | Superseded by D-33 and D-35; retired |
| D-09 | Accept bots in several languages | Superseded by D-12; retired |
| D-10 | Python for orchestration and scoring | Accepted, narrowed by D-24; the pipeline is Python (D-33) |
| D-11 | Remove the unused Terraform configuration | Accepted |
| D-12 | Contestants submit the exchange, not a bot | Accepted |
| D-13 | Plain TCP with fixed-size binary messages, frozen in `contract/` | Accepted |
| D-14 | Prices as integer ticks | Accepted |
| D-15 | The ACK carries the quantity left after matching | Accepted |
| D-16 | One fixed order of replies, so a single session has one correct output | Accepted |
| D-17 | Limit orders only; orders outlive their session; self-trades allowed | Accepted |
| D-18 | Build the new parts alongside the old flow, retire it at the end | Done (D-38) |
| D-19 | The reference exchange is a new single-threaded program | Accepted |
| D-20 | Order book: sorted price map, list per level, index into the lists | Accepted |
| D-21 | Session ids from a counter, order ids per session | Accepted |
| D-22 | Reference exchange behaviour where the protocol is silent | Accepted |
| D-23 | Process hygiene: signalfd shutdown, explicit exit codes, line-buffered logs | Accepted |
| D-24 | The load generator is a new C++ program, not the Python bot fleet | Accepted |
| D-25 | Open-loop load, latency measured from the scheduled send | Accepted |
| D-26 | Check replies under load; leave matching correctness to the replay | Accepted |
| D-27 | Static binaries in empty container images | Accepted for the platform's own programs; see D-34 for submissions |
| D-28 | Submission pipeline: hashed ids, network-free builds, one run at a time | Accepted; built as D-32 to D-36 |
| D-29 | Correctness by byte-for-byte replay against the reference exchange | Accepted; built as D-37 |
| D-30 | C++17 and Make for platform code | Accepted |
| D-31 | eBPF kernel latency probes | Not implemented |
| D-32 | Intake: checked archives, ids from a hash, one unfinished submission per contestant | Accepted |
| D-33 | A Redis list as the queue, and one runner on the host driving the docker CLI | Accepted |
| D-34 | Builds: three build styles, no network, and the same image runs the program | Accepted |
| D-35 | Running a submission: loopback only, the load generator in the same network namespace, pinned cores | Accepted |
| D-36 | Scoring: every run must pass, rank by the fastest of three runs' p99, the latest scored submission counts | Accepted |
| D-37 | The correctness replay: a sentinel cancel, a Python client in a stock container, run before the load test | Accepted |
| D-38 | Retire the bot flow, and keep all Python in one pipeline package | Accepted |
| D-39 | The leaderboard page polls the API instead of following a stream | Accepted |

---

## Original platform: contestants submit bots

### D-01: C++ for the matching engine

**Context.** The engine is the component whose latency is measured, so it needs predictable timing.

**Decision.** Write it in C++. The reasons recorded in DESIGN_COMPREHENSIVE.md are: no garbage-collector pauses, control over memory layout, lock-free data structures, CPU pinning and epoll, and an efficient binary wire format.

**Alternatives.** None are recorded.

**Consequences.** It still holds: the reference exchange (D-19) and the load generator (D-24) are C++ too, and share one protocol header (`contract/exchange_protocol.h`). The cost is memory-safety bugs. The review found a NaN price that was undefined behaviour as a `std::map` key, and quantities that wrapped negative when stored in an `int`. Both are fixed: the gateway now rejects such orders.

**Status.** Retired with the old engine (D-38). The choice of C++ carries on in the reference exchange (D-19) and the load generator (D-24).

### D-02: WebSocket between bots and engine

**Context.** Bots, mostly Python, needed to send orders to the engine.

**Decision.** Use WebSocket (RFC 6455) carrying a 32-byte binary order, with the server side hand-written in the engine.

**Alternatives.** Raw TCP was rejected at the time as "not standardised". HTTP was ruled out as request-response, and gRPC as too heavy.

**Consequences.**
- The engine carries its own HTTP-upgrade parser, SHA-1 and base64, which is code with nothing to do with matching.
- That parser buffered handshake bytes without limit, so a client that never finished its headers could grow the gateway's memory forever. Since fixed with an 8 KiB cap.
- Orders flow one way only: the engine never replies, so clients can't learn whether an order was accepted or filled.

**Status.** Superseded by D-13, and retired with the old engine (D-38).

### D-03: Gateway thread, lock-free queue, pinned matching thread

**Context.** Many connections feed one order book.

**Decision.** An epoll thread parses orders and pushes them onto a lock-free multi-producer queue. A matching thread pinned to core 1 drains it, and a third thread, pinned to core 3, publishes trades to Kafka through another queue.

**Alternatives.** A mutex-protected queue, rejected for lock contention.

**Consequences.**
- Matching never waits on network I/O.
- Every order crosses threads once on the way in, and there is no path back out, which is what made D-02's lack of replies hard to change.
- Adding replies would need a second queue back to the gateway and another thread handoff per order, plus decisions about ordering across those threads.
- The fixed core numbers assume the machine has cores 1 to 3 free. In Kubernetes that needs the CPU Manager's static policy (see `infra/README.md`).

**Status.** Superseded by D-19, and retired with the old engine (D-38).

### D-04: `std::map<double, std::vector<Order>>` order book

**Context.** The book needs price-ordered levels with FIFO order within each level, and a way to find an order to cancel it.

**Decision.** One sorted map per side, keyed by a `double` price, with a vector of orders per price. An `unordered_map<int, location>` records each order's vector index.

**Consequences.**
- *Quadratic sweeps.* Filling an order erases it from the front of its vector, which shifts the rest, and then every shifted order's recorded index has to be refreshed. One order sweeping a level of n orders therefore costs O(n²). Measured: 0.13 s for 10,000 resting orders, 0.56 s for 20,000 and 2.1 s for 40,000, quadrupling each time the count doubles.
- *Order-id collisions.* The index is keyed on the client's order id alone, so two bots both using id 1 overwrite each other's entry.
- *Unsafe prices.* A `double` key allows NaN, which breaks the map's ordering (undefined behaviour), and makes two correct engines disagree in the last bit, which rules out exact comparison.
- *Unreachable cancels.* The cancel function was implemented but unreachable: the wire format has no cancel message.

**Status.** Superseded by D-20, and retired with the old engine (D-38).

### D-05: Kafka between the engine and the scorer

**Context.** Trades had to reach a scoring service without the engine waiting on it.

**Decision.** The engine publishes every trade to Kafka as a 60-byte event. A Python scoring engine consumes the topic, checks the events, and writes scores to Redis.

**Alternatives.** Writing straight to Redis was rejected as not durable. A file log was rejected because it would mean recovery logic and no consumer groups.

**Consequences.**
- Scoring is decoupled, and its crashes don't lose trades.
- The scorer can only judge what the engine chooses to publish, which leads to three problems:
  - Time priority can't be checked, because events carry no arrival order for the resting order.
  - Over-filling can't be checked, because events carry no submitted quantity.
  - A gap in the event sequence, from a full queue or an engine restart, disqualifies the contestant even if the matching was right.
- The engine ignores publish errors.
- Kafka and Zookeeper account for most of the Compose stack's startup time.
- This only worked while the platform wrote the engine. Once the engine is the contestant's, its own event stream is evidence from the party being judged.

**Status.** Superseded by D-25 (measure from the client) and D-29 (check correctness by replay). Retired (D-38).

### D-06: Score on latency the engine reports about itself

**Context.** The score is throughput divided by p99 latency.

**Decision.** Use t2 − t1: the engine stamps an order when its gateway parses it (t1) and when it trades (t2), and puts both in the Kafka event.

**Consequences.**
- *Clock-limited.* On the machine that produced the baseline, the system clock ticks every 1.19 µs and a reading costs about 1.4 µs. Every percentile in `results/` (3.56, 7.12, 8.31, 9.50, 14.25, 16.62 µs) is a multiple of that tick, so figures under about 10 µs are mostly clock, not engine.
- *Blind spots.* It leaves out time spent in the kernel and in the client, and an engine that stalls before stamping t1 looks fast.
- *Untrustworthy for contestants.* Once the engine is contestant code, it can write any timestamps it likes.

**Status.** Superseded by D-25. Retired (D-38).

### D-07: Redis, FastAPI and Server-Sent Events for the leaderboard

**Context.** The browser leaderboard needs live scores.

**Decision.**
- The scorer writes to a Redis sorted set and publishes on a Redis channel.
- FastAPI serves a snapshot endpoint and an SSE stream.
- React and Vite render it.

**Alternatives.** DESIGN.md records two choices. SSE over WebSocket, because the feed only goes one way, and the browser's `EventSource` reconnects by itself. FastAPI over Flask, because its async handlers can wait on Redis without blocking other requests.

**Consequences.** It is simple and works. Scores are in memory only and disappear when Redis restarts. The leaderboard shows bot-flow metrics, and will need new columns (submission status, client-side latency, throughput) once exchanges are scored.

**Status.** Redis and FastAPI remain, now for exchange submissions. The scorer and the event stream are gone: the page polls the API (D-39).

### D-08: Kubernetes (Minikube) sandbox for contestant code

**Context.** Untrusted contestant code has to run without reaching the internet or the host.

**Decision.** The orchestrator builds each submission into an image and runs it as a pod in Minikube:
- in the `evaluation-sandbox` namespace, at the "restricted" Pod Security level;
- as a non-root user, with all Linux capabilities dropped;
- behind a NetworkPolicy that allows outbound TCP on port 8080 only.

**Consequences.**
- *The NetworkPolicy may do nothing.* It only takes effect if the cluster's network plugin enforces NetworkPolicy, which Minikube's default plugin does not. The README now starts Minikube with Calico.
- *It is also open.* Because the engine runs on the host, outside the cluster, the policy cannot name it. It allows port 8080 to *any* address, internet hosts included.
- *The build is unsandboxed.* The image build runs on the host with network access.
- *The orchestrator can't start from the upload API under Compose.* That container has no Docker CLI and no kubeconfig, so dashboard uploads never get evaluated.
- *It is heavy.* Kubernetes is a lot to run for one pod at a time on one machine.

**Status.** Superseded by D-33 and D-35, which run exchanges in plain Docker. Retired with `infra/` (D-38).

### D-09: Accept bots in several languages

**Context.** The original design called for "polyglot" submissions: contestants could write bots in Python, Rust, Go or C++.

**Decision.** The orchestrator detects the language (Rust, Go, Python, or C++ as the fallback) and writes a Dockerfile from a template.

**Consequences.** In practice only Python works:
- The SDK (`sample_bot/sandbox_sdk.py`) exists only in Python.
- The Go and Rust templates were never tested.
- The C++ template always fails: one of its two `COPY` steps names a path that does not exist.

**Status.** Superseded by D-12. Submissions are C++ exchanges (D-34). Retired (D-38).

### D-10: Python for orchestration and scoring

**Context.** Orchestration, scoring and the API are not on the latency-critical path.

**Decision.** Python, using the official Kubernetes client, confluent-kafka, redis-py and FastAPI.

**Consequences.** It was quick to build and is easy to test (pytest, with fakes for the Kubernetes API). It is not suitable for anything that measures latency at the microsecond level, which is why D-24 moved load generation to C++. Python remains the right choice for the pipeline (D-28) and for test harnesses: `contract/protocol.py` drives every end-to-end test.

**Status.** Accepted, narrowed by D-24. The orchestrator and scorer it covered are retired (D-38); the pipeline that replaced them is Python too (D-33).

### D-11: Remove the unused Terraform configuration

**Context.** `terraform/` described a Google Cloud deployment that had never been applied.

**Decision.** Delete it.

**Consequences.** Less to keep in step with the code: it had already drifted from what Compose runs. A cloud deployment, when needed, starts from scratch, and can be shaped around the exchange-submission flow rather than the bot flow.

**Status.** Accepted.

---

## Rework: contestants submit the exchange

### D-12: Contestants submit the exchange, not a bot

**Context.**
- The intended contest format is the one in `architecture.md`, which is also the one used by a sample repository of a comparable contest: contestants build an exchange, and a shared bot fleet drives it.
- The repo had drifted into running contestants' *bots* against the platform's engine.

**Decision.** A submission will be a C++ matching engine speaking a fixed protocol (D-13). The platform supplies the clients (D-24), the reference exchange (D-19) and the scoring.

**Alternatives.** Keep bot submissions. That would have kept a working flow, but it is not the intended contest, and its scoring depended on the engine reporting about itself (D-05, D-06).

**Consequences.**
- Measurement has to move to the client side (D-25).
- Correctness can be checked against a known-correct exchange (D-29) instead of heuristics.
- The bot SDK, the language templates and most of the Kafka scoring path will go.
- The review's bugs that live in those parts no longer need fixing:
  - the false disqualification on event gaps;
  - TPS inflated by self-trades;
  - trusting the bot's clock;
  - the broken C++ bot template.

**Status.** Accepted, and complete: the protocol, reference exchange, load generator, pipeline (D-32 to D-36) and replay (D-37) are built, and the bot flow is retired (D-38).

### D-13: Plain TCP with fixed-size binary messages, frozen in `contract/`

**Context.** Contestants and the platform need a protocol both sides can build against without talking to each other.

**Decision.**
- Plain TCP on port 9000.
- Little-endian messages of fixed size, each with a 4-byte header: type, version, length.
- Clients send NEW_ORDER (32 bytes) and CANCEL (16). The exchange sends ACK (16), CANCELLED (16), FILL (40) and REJECT (16, with five reason codes).
- The layout lives in `contract/exchange_protocol.h` (C++) and `contract/protocol.py` (Python). Both are tested against the same example bytes, which are also printed in `contract/PROTOCOL.md`.

**Alternatives.**
- WebSocket (D-02): every contestant would implement the upgrade and frame masking before writing any matching code.
- A text protocol like `architecture.md`'s `BUY 100 105`: parsing costs, and formats are ambiguous.
- FIX: far more than one instrument with limit orders needs.
- Protobuf or FlatBuffers: a dependency and a build step for contestants, and variable-length encodings.

**Consequences.**
- Framing is the only networking contestants must get right: read the header, then wait for `length` bytes.
- Fixed sizes allow `memcpy` straight into a struct.
- The version byte lets the protocol change later without silent misreads.
- Using order id 258 (0x0102) in the examples makes byte-order mistakes visible.
- It is a custom protocol. Clients and tools must be written for it; `contract/protocol.py` covers Python.

**Status.** Accepted.

### D-14: Prices as integer ticks

**Context.** The old engine used `double` prices (D-04).

**Decision.** Prices are signed 64-bit whole numbers of ticks. What a tick is worth is not the exchange's concern.

**Consequences.**
- Two correct exchanges produce identical bytes, which D-29 depends on.
- There is no NaN, and no rounding when comparing prices.
- The field is signed so that a negative price arrives as negative and is rejected (INVALID_PRICE), instead of wrapping to a huge positive one.
- Any display in currency has to convert.

**Status.** Accepted.

### D-15: The ACK carries the quantity left after matching

**Context.** Latency is timed by the client from sending an order to receiving its ACK. If the ACK depended on nothing, an exchange could send it straight from its network thread, before or without matching, and post an unbeatable latency.

**Decision.** The ACK carries `leaves`, the quantity left resting once the order has matched. The ACK is sent before the order's fills, and an early ACK is a protocol violation.

**Alternatives.**
- Time to the last fill: but orders that rest have no fills, and the end of a sweep is ambiguous.
- Time to the ACK with no content: that is the loophole itself.

**Consequences.** The measured latency necessarily includes matching. The load generator checks the promise afterwards: once all replies are in, no order may have more left than its ACK said ("fills missing after ACK").

**Status.** Accepted.

### D-16: One fixed order of replies, so a single session has one correct output

**Context.** Comparing an exchange with the reference (D-29) only works if the correct output is unique.

**Decision.** PROTOCOL.md fixes:
- **Order of replies:** ACK first, then for each trade the resting order's FILL, then the incoming order's FILL.
- **Reject precedence:** side, then price, then quantity, then duplicate id. The first that applies wins.
- **Trade ids:** count 1, 2, 3, … across the exchange.
- **Processing order:** one session's messages are handled in the order they were sent.

**Consequences.**
- With one session, the output is fully determined by the input, so the replay can compare bytes.
- Contestants have less freedom. For example, they cannot report the incoming order's fills as one aggregated fill.
- Across sessions there is no ordering to keep, so load runs (D-26) can only check consistency, not exact output.

**Status.** Accepted.

### D-17: Limit orders only; orders outlive their session; self-trades allowed

**Context.** Every rule in the protocol is something every contestant must implement and the reference must match.

**Decision.**
- **Order types:** one instrument, limit orders only, resting until filled or cancelled.
- **Disconnects:** when a session disconnects, its resting orders stay in the book. They can still trade, but their fills go nowhere.
- **Self-trades:** orders from the same session may trade with each other.
- **Reusing ids:** an order id may be reused once the earlier order with that id has left the book.

**Alternatives.**
- Market and immediate-or-cancel orders: `architecture.md` lists market orders. Deferred, because limit orders are enough to judge matching quality, and each extra type is more surface area for contestants.
- Cancel all of a session's orders when it disconnects: common at real exchanges. Rejected because it is more work for every contestant, and the platform's clients stay connected for a whole run anyway.
- Self-trade prevention: unnecessary, because the platform controls every client.

**Consequences.**
- The protocol stays small.
- Market orders can come in a later protocol version.
- Fills to closed sessions are counted and dropped (`replies_dropped` in the reference exchange's shutdown summary).
- The load generator must be pointed at a freshly started exchange: orders left by an earlier run would trade with the new one.

**Status.** Accepted.

### D-18: Build the new parts alongside the old flow, retire it at the end

**Context.** The bot flow still runs (Compose, the orchestrator, `bench/run_loadtest.py`) and depends on the old engine and the bot fleet.

**Decision.** Build the new components in new directories (`contract/`, `reference-exchange/`, `loadgen/`) and leave the old ones in place. Remove the old flow as one deliberate step once the pipeline replaces it.

**Alternatives.** Convert the old engine and bot fleet in place. That would break the running flow for the length of the rework.

**Consequences.**
- Nothing that worked stopped working.
- For a while there are two engines, two traffic generators and two protocols.
- The docs have to say which flow each part belongs to: DESIGN.md §15, the README's "Where this is heading", and the status column above.
- Bugs that live only in the old flow are left unfixed on purpose.

**Status.** Done. The old flow ran until the pipeline (D-32 to D-36) and the replay (D-37) were working, and was then removed (D-38).

### D-19: The reference exchange is a new single-threaded program

**Context.** The platform needs an exchange that is exactly right, to compare submissions against (D-29) and to give contestants as starter code.

**Decision.** A new program, `reference-exchange/`. One thread runs one epoll loop that reads, matches and writes. Each loop pass sends one reply batch per session.

**Alternatives.** Port the old engine onto the new protocol. Its threads and queues exist to feed Kafka (D-03), and replies would have needed a second queue and another thread handoff per order.

**Consequences.**
- *Deterministic.* One thread handles messages in arrival order, so the same input always gives the same output.
- *Easy to check and to fork.* About 650 lines of C++.
- *Fast enough at contest rates.* On loopback, one order at a time, a round trip takes about 30 µs at p50 and 43 µs at p99, measured by a client over 100,000 orders. Docker's published-port proxy adds about 30 µs more.
- *Throughput is capped by one core.* Under the load generator, order latency is 35 µs at p50 at 20,000 requests per second, and 162 µs at 200,000. That is room for contestants to win.
- *Two engines until the old flow is retired* (D-18).

**Status.** Accepted.

### D-20: Order book: sorted price map, list per level, index into the lists

**Context.** D-04's book was quadratic on sweeps and mixed up order ids across clients.

**Decision.**
- **Price levels:** one `std::map<int64_t, std::list<RestingOrder>>` per side, best price first.
- **Index:** an `unordered_map` keyed by (session, order id) holds each resting order's list iterator.
- **Matching:** done before any reply is sent, so the ACK can carry the final quantity left (D-15).
- This is the structure `architecture.md` specified.

**Alternatives.**
- Keep vectors and mark cancelled orders lazily: this complicates iteration.
- Arrays indexed by price: the fastest option, but it assumes a bounded price range. It is left to contestants as an optimisation.

**Consequences.**
- Fills from the front of a level and cancels from the middle are both O(1), because list iterators stay valid when other entries are removed.
- Sweeping 200,000 resting orders takes 0.06 s. A regression test fails, rather than hangs, if this ever turns quadratic again.
- The cost is a heap allocation per resting order and per new price level. The reference exchange's README points to pools or price arrays as a contestant's first speed-up.

**Status.** Accepted.

### D-21: Session ids from a counter, order ids per session

**Context.** In the old engine, order ids were global (D-04). And the obvious session key, the socket's file descriptor, is reused by the kernel as soon as a connection closes.

**Decision.** Each connection gets the next number from a 64-bit counter, never reused. Orders are looked up by (session, order id).

**Consequences.**
- Two clients can both use id 1.
- A new connection that happens to get a closed one's file descriptor does not inherit its order ids or receive its fills.
- A test reconnects on a reused descriptor to prove it.
- Clients choose their own ids freely, but must not reuse the id of one of their orders that is still resting.

**Status.** Accepted.

### D-22: Reference exchange behaviour where the protocol is silent

**Context.** Several situations are not, and need not be, defined by PROTOCOL.md.

**Decision.** The reference exchange:
- **Malformed message:** sends any replies owed for earlier valid messages, then disconnects the client.
- **Half-closed client:** when a client shuts down its sending side, sends everything owed, then closes.
- **Slow reader:** disconnects a client that leaves more than 64 MiB of replies unread.
- **Closed sessions:** drops replies addressed to them.

**Consequences.**
- A client, such as a test or the future replay, can send all its orders, shut down writing, and read to EOF to get the complete output.
- A stuck client cannot exhaust the exchange's memory.
- The 64 MiB limit itself has no automated test: triggering it means sending about 128 MB of orders.
- These behaviours are not part of the contract, so contestants' exchanges may differ, and the platform must not depend on them when talking to submissions.

**Status.** Accepted.

### D-23: Process hygiene: signalfd shutdown, explicit exit codes, line-buffered logs

**Context.** The old engine:
- ignored a failed `bind` and kept running, accepting nothing;
- had no SIGTERM handling, so `docker stop` waited out its timeout and then killed it;
- printed metrics into a fully buffered stdout. Under Docker, stdout is never a terminal, so metrics reached `docker logs` minutes late. Measured: no metric blocks in 3.5 s with stdout piped.

**Decision.**
- SIGTERM and SIGINT arrive through a `signalfd` in the epoll loop, so a stop cannot fall between two checks.
- Exit codes are explicit. Reference exchange: 0 on a clean stop, 1 if it cannot listen, 2 on bad arguments. Load generator: 0 pass, 1 violation, 2 unreachable, 3 bad arguments.
- stdout is line-buffered from the first line of `main`.

**Consequences.**
- `docker stop` on the reference exchange finishes in about half a second, and the exchange prints a summary on the way out.
- A busy port is an immediate, visible error.
- Scripts and the pipeline can act on exit codes without parsing output.
- The one-line stdout fix was also applied to the old engine, whose metrics now appear every second (three blocks in 3.5 s).

**Status.** Accepted.

### D-24: The load generator is a new C++ program, not the Python bot fleet

**Context.**
- Measuring exchanges needs a client that sends orders, reads every reply and times it.
- The bot fleet speaks the old protocol and never reads replies.
- In Python, per-message overhead is tens of microseconds, with occasional millisecond pauses. That is more than the reference exchange's whole round trip.

**Decision.** A new C++ program, `loadgen/`, sharing `contract/exchange_protocol.h`. Each thread owns several sessions and busy-polls its sockets while sending on schedule.

**Alternatives.**
- Convert the bot fleet: it would mostly measure Python.
- The market-maker, noise and momentum bots `architecture.md` describes: a seeded order mix gives the same load more reproducibly.

**Consequences.**
- It keeps to schedule at up to 200,000 requests per second (four threads) on loopback, with send lag under 11 µs at p99, so the exchange is the bottleneck, as intended.
- Each sending thread keeps one core fully busy.
- The bot fleet stays for the old benchmark (D-18).

**Status.** Accepted.

### D-25: Open-loop load, latency measured from the scheduled send

**Context.**
- A client that waits for each reply before sending the next slows down whenever the exchange does. A 100 ms stall then shows up as one slow request instead of hundreds, an error called coordinated omission.
- The exchange's own timestamps can't be trusted once it is contestant code (D-06).

**Decision.**
- Requests go out on a fixed schedule whatever the exchange is doing.
- Each request's latency is measured from its *scheduled* send time to its ACK or REJECT, on the client's monotonic clock.
- The report also gives latency from the actual send, and the send lag, so that a load generator falling behind is visible.

**Consequences.**
- Stalls show up in the figures. A test injects a 0.4 s stall through a proxy and requires the maximum latency to reflect it.
- The figures include the kernel and the network path, which is what a trading client actually experiences, but also the load generator's own overhead. That overhead is the same for every submission, and the send lag reports it.
- The clock's resolution limit (D-06) still applies to client-side figures, but round trips of tens of microseconds sit well above a 1.19 µs tick.

**Status.** Accepted.

### D-26: Check replies under load; leave matching correctness to the replay

**Context.** Under load with many sessions, the correct output is not unique (D-16), so it cannot be compared with a reference. But an exchange that loses or garbles replies under load must still fail.

**Decision.** The load generator checks only what one client can know:
- replies come once each and in order;
- no fill arrives before its ACK or exceeds what is left, and each fill's `leaves` adds up;
- no trade is outside the order's limit;
- a cancel returns what was left, and is refused only once the order has filled;
- no valid order is rejected;
- no ACK promises fills that never come.

At the end, every trade id must appear in exactly two fills with matching price and quantity, and the ids must have no gaps. A request unanswered for `--stall-timeout` ends the run.

**Consequences.**
- Lost, duplicated, reordered or inconsistent replies are caught. Tests damage a real exchange's replies through a proxy in five ways, and each is caught.
- Switching off any one of these checks makes a test fail.
- An exchange that matches the *wrong* orders consistently (time priority broken, say) passes these checks. Catching that is D-29's job.

**Status.** Accepted.

### D-27: Static binaries in empty container images

**Context.** Submissions will run in containers, and the reference exchange and load generator should run the same way.

**Decision.** Build in an Alpine image, link statically, and ship only the binary on a `scratch` base, running as a non-root user.

**Consequences.**
- The images are 2.86 MB (exchange) and 3.26 MB (load generator), with nothing in them but the binary: no shell and no libraries.
- One pitfall was found and fixed. Copying a source directory that contained a host-built `build/` made `make` skip the static build, and the image shipped a dynamic binary that could not start ("exec: no such file or directory"). `.dockerignore` now excludes those directories.
- Debugging inside the container is impossible, because there is no shell. Run the binary on the host instead.

**Status.** Accepted.

### D-28: Submission pipeline: hashed ids, network-free builds, one run at a time

**Context.**
- The upload endpoint takes a free-form contestant id (it once allowed path traversal; that is fixed).
- It has no size limit.
- It starts the orchestrator in a container that cannot run it (D-08).
- Concurrent uploads overwrite each other's pod.

**Decision (proposed).**
- **Intake:** cap the upload size, and derive the submission id from a hash of its contents.
- **Build:** build in Docker with `--network none` into one static binary.
- **Run:** run submissions one at a time from a Redis queue, each with a status: received, building, running, scored, rejected. Start the binary in a container, wait for port 9000, run the load generator, then the replay.
- **Isolation:** plain Docker first. Kubernetes (`infra/k8s/`) later, if needed.

**Alternatives.** Firecracker microVMs, build attestation and seccomp filtering, as in the sample contest repository. These are stronger isolation, but much more to build and run for a local contest.

**Consequences (expected).**
- It removes the review's remaining pipeline bugs: uploads that can't be evaluated, runs overwriting each other, and unsandboxed builds.
- Docker's isolation is weaker than a VM's. Builds with no network, non-root users, resource limits and an empty image narrow what a submission can do, but don't guarantee it.

**Status.** Accepted, and built as D-32 to D-36. Two points changed in the building: submissions run in the builder image, not an empty one (D-34), and the queue statuses are queued, building, running, scored and failed.

### D-29: Correctness by byte-for-byte replay against the reference exchange

**Context.** Heuristic checks on an exchange's own output cannot catch wrong-but-consistent matching (D-05, D-26).

**Decision (proposed).** Send a seeded sequence of orders and cancels over one session to both the submission and the reference exchange. Compare every reply byte for byte. D-14, D-16 and D-21 together make the correct output unique.

**Consequences (expected).**
- Any deviation from PROTOCOL.md's matching rules on the replayed sequence is caught, time priority included.
- The sequence must be chosen to exercise each rule: crossing at several levels, partial fills, cancels from the middle of a level, every reject reason.
- Behaviour only reachable with several sessions, such as fills to a closed session, is not covered.

**Status.** Accepted, and built as D-37.

### D-30: C++17 and Make for platform code

**Context.** `architecture.md` lists C++23 and CMake. The existing engine was built as C++17 with a direct `g++` command.

**Decision.** The protocol header, reference exchange and load generator are C++17 and build with small Makefiles.

**Consequences.**
- The header that contestants include compiles with any compiler from the last several years, including the Alpine 3.19 compiler in the images.
- Each Makefile is about 25 lines, with `make test` running every suite.
- Contestants are not bound by this. The pipeline (D-28) will have to accept a CMake project, a Makefile, or a plain set of `.cpp` files, and will choose a language standard.

**Status.** Accepted.

### D-31: eBPF kernel latency probes

**Context.** DESIGN_COMPREHENSIVE.md (ADR-004) proposed optional eBPF probes to separate kernel from userspace latency.

**Decision.** Recorded as a future enhancement. Never built.

**Consequences.** None yet. With latency now measured from the client (D-25), kernel time is part of what is scored, so splitting it out would be for diagnosis, not scoring.

**Status.** Not implemented.

### D-32: Intake: checked archives, ids from a hash, one unfinished submission per contestant

**Context.** The bot flow's upload endpoint had no size limit. It extracted whatever the zip held, and a contestant's upload replaced their previous one while it was still being evaluated (D-28).

**Decision.**
- **Checks.** The API checks every upload before storing it, and the runner checks it again before unpacking ([`pipeline/archive.py`](pipeline/archive.py)). Refused:
  - archives over 1 MiB, with over 200 files, or over 10 MiB unpacked;
  - names outside letters, digits, `.`, `_` and `-`, which rules out absolute paths and `..`;
  - symbolic links and encrypted entries;
  - archives with nothing to build.
- **Ids.** A submission's id is the first 16 hex digits of SHA-256 over the contestant's name and the archive's bytes.
- **One at a time.** Each contestant may have one unfinished submission. A Redis `SET NX` on `exchange:active:<contestant>` enforces it, and is cleared when the run ends.

**Alternatives.**
- Random ids. These would make every re-upload a new run.
- Python's `extractall` alone. It already drops `..` from names, but it would unpack any number of files and any amount of data.
- A per-contestant rate limit by time. It is harder to explain than "wait for your last one to finish", and still lets the queue fill.

**Consequences.**
- **Path escapes and zip bombs.** Both are refused before anything is written. Tests cover each case: `..`, absolute paths, symbolic links, an 11 MiB file of zeros that compresses to a few KiB, too many files, and duplicate names.
- **Identical uploads.** Uploading the same archive again returns the existing record instead of queueing a second run. A contestant who wants a re-run of a failed submission has to change something. The exception is a run that failed through the platform's fault (stage `platform`), which an identical upload queues again.
- **Queue fairness.** One contestant cannot fill the queue. Others queue behind at most one submission per contestant.
- **Upload size is checked late.** The size check runs after the web server has received the upload, so a huge upload still costs bandwidth and temporary disk. A reverse proxy limit would stop it earlier; for a local contest this is accepted.

**Status.** Accepted.

### D-33: A Redis list as the queue, and one runner on the host driving the docker CLI

**Context.** The bot flow started the orchestrator from inside the API's container, which has no Docker and no cluster access, so under Compose nothing was ever evaluated (D-08). Submissions must be measured one at a time, or they compete for CPU (D-28).

**Decision.**
- **The queue.** The API pushes ids onto a Redis list.
- **The runner.** A single runner process on the host ([`pipeline/runner.py`](pipeline/runner.py)) takes them one at a time. It does each step by calling the `docker` command line with `subprocess`.
- **Taking a job.** `BLMOVE` moves the id from the queue to a "running" list in one atomic step. On start, the runner moves anything left in that list back to the front of the queue, and removes any containers carrying its label.
- **One runner only.** A file lock (`flock`) refuses a second runner.
- **Storage.** The uploaded zip is stored in Redis next to its record, so the API's container and the runner share no files.

**Alternatives.**
- Mounting the Docker socket into the API container. That gives the API root on the host.
- A task framework such as Celery. It is more to learn and run than one list and one loop.
- The Docker SDK for Python. The CLI calls are the same commands an operator would type, which makes each step easy to check by hand.
- A shared upload directory. Files written by the API's root user would be awkward for the host user to clean up.

**Consequences.**
- **Crashes lose nothing.** If the runner dies or is stopped mid-run, the submission is run again on the next start. This was tested by sending SIGTERM during a load test: the containers were removed, and on restart the submission was requeued and scored.
- **One more process.** The operator starts the runner separately from Compose.
- **Timeouts.** One bug was found by the end-to-end smoke test. redis-py 8 gives up on any read after 5 seconds unless told otherwise, so the runner's 5-second wait on an empty queue crashed it. The client now sets a 30-second timeout, and a test waits 6 seconds.
- **Storage limit.** Sources in Redis cost at most 1 MiB each and are never deleted. That is fine for a contest's few hundred submissions, but not without limit.

**Status.** Accepted.

### D-34: Builds: three build styles, no network, and the same image runs the program

**Context.** D-30 left open how contestants build: CMake, a Makefile, or bare `.cpp` files. A build runs contestant code (a Makefile can run anything), so it must be contained like the exchange itself.

**Decision.**
- **One builder image** ([`pipeline/Dockerfile`](pipeline/Dockerfile)): Alpine 3.19 with g++ 13, make and CMake, and `exchange_protocol.h` on the include path.
- **The build style** follows what the archive holds:
  - a `CMakeLists.txt` builds the target `exchange`;
  - a `Makefile` must produce `./exchange`;
  - otherwise every `.cpp` and `.cc` file is compiled with `g++ -std=c++20 -O2 -pthread`.
- **The build container** has no network, runs as the runner's own user, has a read-only root filesystem, 2 GiB of memory, 4 CPUs and 512 processes, and gets 5 minutes.
- **The program runs in the same image**, not an empty one.

**Alternatives.**
- Requiring static linking and an empty image, as D-27 does for the platform's own programs. A contestant's CMake or Makefile settings decide the linking, so the platform cannot force it.
- Allowing the network during the build so dependencies can be downloaded. Then a build could fetch anything at all.

**Consequences.**
- All three styles build and score the reference exchange in the tests.
- With no network, a build that tries to download something fails. A test runs `wget` in a Makefile, and the build fails.
- Files the build writes belong to the runner's user, so they are deleted after each run.
- The image is 399 MB, against D-27's 3 MB. This doesn't matter, since it is built once per host.
- A build that runs too long is stopped, and its container removed. Stopping the `docker` client alone would leave the container running; a test checks for that.

**Status.** Accepted. Settles the build question D-30 left open; D-27 still applies to the platform's own programs.

### D-35: Running a submission: loopback only, the load generator in the same network namespace, pinned cores

**Context.** The exchange has to be reachable by the load generator, and by nothing else. Measurements of different submissions have to be comparable.

**Decision.**
- **The exchange's container** starts with `--network none`, so it has only a loopback interface.
- **The load generator** runs in a second container started with `--network container:<exchange>`. It joins that loopback and connects to 127.0.0.1:9000.
- **Pinned cores.** Each gets its own fixed CPU cores (`--cpuset-cpus`, 2 for each by default).
- **Limits on the exchange:**
  - 1 GiB of memory with no swap, and 64 processes;
  - a read-only root filesystem, with a 64 MiB `/tmp`;
  - no capabilities, `no-new-privileges`, and user 10001.
- **Waiting for start-up.** The load generator retries its first connection for 10 seconds, which is the wait for the exchange to start.
- **Diagnosing failure.** After the run, `docker inspect` tells apart an exchange that ran out of memory, one that exited, and one that never listened.

**Alternatives.**
- A Docker network shared by both containers. The exchange would also reach the internet, or need an `--internal` network to prevent it.
- Publishing port 9000 to the host. Again, the exchange would need a network with outside access.
- `--cpus` quotas instead of pinned cores. A quota throttles a busy process in 100 ms slices, which would show up as latency spikes; pinned cores do not.

**Consequences.**
- **No outside network.** The exchange cannot reach anything outside its loopback. A test exchange starts only if an outbound connection fails, and it does start.
- **Clear failure reasons.** Each way an exchange can fail gets its own reason, and each has a test: it never listens, it exits at once, it crashes mid-run, it runs out of memory, or it sends wrong replies.
- **Speed.** Loopback inside a namespace is as fast as the host's. The reference exchange's median order latency is 33–36 µs in the pipeline, against 35–37 µs run directly on the host.
- **Isolation limits.** Pinning stops the two containers competing with each other. It does not stop the rest of the machine from using those cores. And this is still container isolation: the containers share the host's kernel (D-28).

**Status.** Accepted.

### D-36: Scoring: every run must pass, rank by the fastest of three runs' p99, the latest scored submission counts

**Context.** D-25 measures latency from the client. Something has to turn a run's report into a rank, and the first version ranked on one run's p99.

**Decision.**
- **Three runs.** The pipeline runs the load test 3 times, each in a fresh container, with the same seeded workload: 20,000 requests/s over 8 connections for 15 s, with 3 s of warmup.
- **Pass or fail.** A run with any protocol error fails the submission. So does a run in which the exchange crashes, runs out of memory or never accepts a connection.
- **Ranking.** Otherwise, the submission's score is the lowest p99 order latency of the three runs. Lower ranks higher.
- **Which submission counts.** A contestant's latest scored submission is the one ranked.
- **Transparency.** All three p99s are kept in the record (`runs_p99_us`).

**Alternatives.**
- **One run's p99.** The same program, scored five times, gave p99s of 85, 92, 98, 431 and 851 µs, so a single run's p99 ranks luck.
- **Median latency.** It is steady (34–36 µs over those runs), but it hides the stalls that matter in an exchange.
- **Median of three runs.** About two runs in five were slow, so a median of three is still often a slow run.
- **The best submission instead of the latest.** That rewards resubmitting the same code until a run is lucky.

**Consequences.**
- **Robust to interference.** Interference from the rest of the machine (other processes on the pinned cores, CPU frequency changes) only adds latency. Keeping the fastest run discards most of it, and a contestant cannot exploit that.
- **Measured.** Four full evaluations of the reference exchange kept p99s of 57, 61, 63 and 66 µs, while their twelve single runs ranged from 57 to 115 µs. The ranking is steady to within about 15%: two contestants closer than that are, in effect, tied on this machine.
- **Cost.** Each submission takes about 50 s, almost all of it the three runs.
- **Not yet in the score.** Throughput (beyond keeping up with the fixed rate), memory use and correctness beyond the load generator's checks. The replay (D-29) will add a pass/fail correctness check before the load test.
- **Still provisional.** The formula is deliberately simple and is the first thing to revisit once real submissions arrive.

**Status.** Accepted.

### D-37: The correctness replay: a sentinel cancel, a Python client in a stock container, run before the load test

**Context.** D-29 decided to compare a submission's replies with the reference exchange's over one session. Building it raised four questions: what sequence to send, how to know every reply has arrived, where the client runs, and how to report a difference usefully.

**Decision.**
- **The sequence** ([`pipeline/replay.py`](pipeline/replay.py)) is 5,000 requests from a seeded random generator:
  - prices within ±5 ticks of one mid price, so orders queue at the same price, sweep several levels and fill in part;
  - about one large order in ten new ones;
  - cancels of live, filled and never-used ids;
  - reused ids (duplicates while the first order rests);
  - orders invalid in every way PROTOCOL.md lists.
- **The end** is marked by a sentinel: a CANCEL for an id the sequence never uses. Replies come in order, so once its REJECT arrives, every earlier request has been answered. A 5-second silence, a closed connection or malformed bytes also end the replay, and the comparison then shows what is missing.
- **The client** is Python, using `contract/protocol.py`. It runs in a stock `python:3.12-slim` container that joins the exchange's loopback, as the load generator does (D-35). It sends from one thread while reading in another, so an exchange that only reads while its replies are being read cannot deadlock it.
- **The comparison.** The reference exchange is started fresh and replayed first, then the submission, also fresh. The reply bytes are compared on the host. A difference is reported as the first reply that differs, what the reference sent, and which request it answers.
- **The order of checks.** The replay runs before the load test, so a fast but wrong exchange fails in about a second, without spending three load runs.

**Alternatives.**
- **A fixed, hand-written sequence.** It is easier to reason about, but covers far less. The seeded generator gives the same sequence every time anyway.
- **Waiting for silence to know the replay is over.** It is slower, and a slow exchange would be cut short.
- **Expected replies checked into the repository.** They would have to be regenerated whenever the sequence changes. Running the reference each time keeps one source of truth.
- **Writing the client in C++, inside the load generator.** It would duplicate the protocol code that `protocol.py` already has, tested.

**Consequences.**
- **Caught by the replay alone.** Reversed time priority (newest first at a price level) passes the load generator's checks but fails the replay. A test shows both. So do dropped fills, exits, crashes and out-of-memory kills, now reported at the `correctness` stage.
- **Speed.** Replaying 5,000 requests to two reference exchanges on the host and comparing the replies took 0.11 s. In the pipeline, starting the containers takes longer than the replay itself.
- **Fresh exchanges only.** Resting orders outlive their session, so a second replay against the same process meets a different book. The pipeline always starts fresh containers, and the README tells contestants to restart before comparing locally.
- **Contestants can run it themselves** with `python3 -m pipeline.replay --port 9000 --against 9001`.
- **Not covered.** Behaviour that needs several sessions, such as orders outliving a closed session, is not compared. Under load it is checked for consistency only (D-26).

**Status.** Accepted.

### D-38: Retire the bot flow, and keep all Python in one pipeline package

**Context.** With exchange submissions built, scored, checked and shown, the bot-submission flow was unused code:
- the old engine (`matching-engine/`);
- the bots (`bot-fleet/`, `sample_bot/`);
- the Minikube orchestrator and its manifests (`infra/`);
- the Kafka scorer (`telemetry/scoring_engine.py`);
- the old engine's benchmark (`bench/`, `results/`).

It still had to be kept working, and its documentation filled most of the design documents. D-18 had planned to remove it at this point.

**Decision.**
- **Delete all of it.** Compose keeps Redis, the API and the page, and drops ZooKeeper, Kafka, the engine and the scorer.
- **Move the API into the pipeline.** All that was left of `telemetry/` was the API, which moves to `pipeline/api.py`. That puts it beside the store and the runner it shares records with, in one Python package with one requirements file.
- **Shorter routes.** There is now one kind of submission, so the routes lose their `exchange` prefix: `/api/v1/submissions` and `/api/v1/leaderboard`.

**Alternatives.**
- **Keep the old flow as a second contest mode.** It measured latencies the engine reported about itself (D-06), and its sandbox had known holes (D-08). Keeping it means maintaining both.
- **Keep `infra/k8s/` for a later move into a cluster.** The manifests described a pod reachable from the bot fleet, which no longer exists. A move into a cluster would start from D-35's container settings instead.

**Consequences.**
- **Size.** The repository loses about 40 files, and Compose loses four services, including Kafka and ZooKeeper, the two largest images it pulled.
- **What the platform is.** It is now: the contract, the reference exchange, the load generator, the pipeline and the page.
- **The old work is not lost.** The old engine's lock-free queues and Kafka offloader remain in git history, for reference.
- **Docs.** DESIGN.md and DESIGN_COMPREHENSIVE.md mostly described the retired flow. They are replaced by one design document for the current system, with the reasons kept here.

**Status.** Accepted.

### D-39: The leaderboard page polls the API instead of following a stream

**Context.** The old page followed a Server-Sent Events stream fed by the Kafka scorer (D-07). That suited a score that changed every second. An exchange's ranking changes when a submission finishes, which takes about a minute.

**Decision.**
- The page fetches `GET /api/v1/leaderboard` every 5 seconds.
- After an upload, it fetches the submission's status every 2 seconds until it is scored or has failed.
- The submission id is kept in the browser's `localStorage`, so a reload keeps following it.
- The charts of the old metrics are dropped, and with them the `recharts` dependency.

**Alternatives.** Keeping the stream. It needs a publisher, a subscription per open page and reconnection handling, to save a few seconds' delay on an event that happens once a minute.

**Consequences.**
- **Simpler API.** It has three plain endpoints and no long-lived connections.
- **Delay.** A new ranking appears within 5 seconds.
- **One bug avoided.** The polling hook keeps its load function in a React ref. Listing the function as an effect dependency would restart the timer, and fetch again, on every render.

**Status.** Accepted.
