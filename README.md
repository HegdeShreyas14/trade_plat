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

## What is in the repository

| Folder | What it is |
|---|---|
| [`contract/`](contract/) | The wire protocol every exchange implements: [`PROTOCOL.md`](contract/PROTOCOL.md), a C++ header and a Python module |
| [`reference-exchange/`](reference-exchange/) | The platform's own exchange, in C++. It defines correct behaviour, and contestants may start from it |
| [`loadgen/`](loadgen/) | The load generator, in C++. It sends orders on a fixed schedule, times every reply and checks each one |
| [`pipeline/`](pipeline/) | Python: the API, the Redis queue, the runner that builds and measures submissions, and the correctness replay |
| [`leaderboard/`](leaderboard/) | The React page: submit an exchange, follow its status, see the standings |

[`DESIGN.md`](DESIGN.md) explains how the system works and why, [`DECISIONS.md`](DECISIONS.md) records each design decision, and [`architecture.md`](architecture.md) compares the original plan with what was built.

## Writing an exchange

1. Read [`contract/PROTOCOL.md`](contract/PROTOCOL.md). Messages are fixed-size binary structs over TCP port 9000.
2. Start from [`reference-exchange/`](reference-exchange/) or from scratch. Its README lists the obvious places to make it faster.
3. Check it locally against the reference, then under load:

   ```bash
   make -C reference-exchange && reference-exchange/build/reference-exchange --port 9001 &
   ./your-exchange &                                  # on port 9000
   python3 -m pipeline.replay --port 9000 --against 9001

   # restart your exchange, then
   make -C loadgen && loadgen/build/loadgen --port 9000 --duration 15
   ```

4. Zip the source and upload it on the leaderboard page. [`pipeline/README.md`](pipeline/README.md) gives the build rules, the limits and how scoring works.

## Running the platform

Needs Linux, Docker with Compose, and Python 3.11 or later.

```bash
docker compose up -d                       # Redis, the API on :8000, the leaderboard on :5173
pip install -r pipeline/requirements.txt
python3 -m pipeline.runner                 # builds its images the first time, then waits for submissions
```

Open http://localhost:5173. The runner runs on the host rather than in Compose because it starts Docker containers itself. If port 6379 is already taken, set `REDIS_HOST_PORT` before `docker compose up`, and pass the same port to the runner with `--redis redis://localhost:PORT/0`.

The API can also be used directly:

| Endpoint | Method | What it does |
|---|---|---|
| `/api/v1/submissions` | `POST` | Multipart form with `contestant_id` and `file`, a `.zip` of at most 1 MiB. Queues it |
| `/api/v1/submissions/{id}` | `GET` | Status, then results or the stage and reason it failed |
| `/api/v1/leaderboard` | `GET` | Each contestant's latest scored submission, ranked by p99 latency |

## Tests

```bash
pip install -r pipeline/requirements.txt httpx pytest
pytest contract/tests pipeline/tests
make -C reference-exchange test
make -C loadgen test
```

Some pipeline tests need `redis-server`, `g++` or Docker, and are skipped without them. The Docker tests do real builds and runs and take about two minutes.
