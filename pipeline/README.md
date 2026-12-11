# Submission pipeline

Takes a contestant's exchange as source code, builds it, checks it against the reference exchange, measures it with the load generator, and ranks it. Submissions are handled one at a time:

```text
upload (API) ──► checks ──► Redis queue ──► runner (on the host)
                                              │
                                              ├─ build:       docker run, no network ─► exchange program
                                              ├─ correctness: the same 5,000 requests to the reference exchange and to
                                              │               the submission, over one session; replies compared byte for byte
                                              ├─ load:        exchange in a container with loopback only; loadgen joins
                                              │               its loopback and drives port 9000; three runs
                                              └─ score:       status + results in Redis, ranked by p99 latency
```

- [`archive.py`](archive.py) checks uploads.
- [`store.py`](store.py) holds the records, the queue and the leaderboard in Redis.
- [`runner.py`](runner.py) does the building, checking and measuring by calling the `docker` command line.
- [`replay.py`](replay.py) is the correctness replay. It needs only the standard library and [`contract/protocol.py`](../contract/protocol.py), so it runs in a plain Python container.
- [`api.py`](api.py) is the HTTP side: it checks and queues uploads, and reports status and the ranking ([`api.Dockerfile`](api.Dockerfile) packages it).
- [`builder.Dockerfile`](builder.Dockerfile) and [`build-exchange.sh`](build-exchange.sh) make the image submissions are built and run in.

The reasons for each choice are in [`DECISIONS.md`](../DECISIONS.md), D-29 and D-32 to D-37.

## For contestants

### What to upload

A `.zip` of your source. It must meet these limits:

- at most 1 MiB as uploaded, at most 200 files, and at most 10 MiB unpacked;
- file and folder names use only letters, digits, `.`, `_` and `-`;
- no symbolic links and no encrypted entries.

If everything is inside one folder, as happens when you zip a folder, that folder is ignored.

The build is chosen by what is at the top of the archive:

| You provide | The pipeline runs | Your program must end up at |
|---|---|---|
| `CMakeLists.txt` | `cmake -DCMAKE_BUILD_TYPE=Release`, then `cmake --build` | a target named `exchange` |
| `Makefile` | `make -j4` | `./exchange` |
| neither | `g++ -std=c++20 -O2 -pthread` on every `.cpp` and `.cc` file | (done for you) |

The compiler is g++ 13 on Alpine Linux 3.19, and CMake and make are installed. [`exchange_protocol.h`](../contract/exchange_protocol.h) is on the include path, so `#include "exchange_protocol.h"` works without shipping a copy.

The build has **no network access**: nothing can be downloaded, so include every dependency in the archive. It must finish within 5 minutes and 2 GiB of memory.

### How it runs

Your program is started with no arguments and must accept connections on TCP port 9000, speaking [`contract/PROTOCOL.md`](../contract/PROTOCOL.md). It runs with:

- 2 CPU cores of its own, 1 GiB of memory with no swap, and at most 64 processes or threads;
- no network apart from loopback, a read-only filesystem apart from `/tmp` (64 MiB), an unprivileged user and no Linux capabilities.

It must accept a connection within 10 seconds of starting. Then it is started afresh for each of two checks:

1. **Correctness.** One connection sends a fixed sequence of 5,000 orders and cancels. Prices sit within a few ticks of each other, so orders queue at the same price, sweep several levels and fill in part; there are cancels of resting, filled and unknown orders, and invalid orders of every kind. Over one session the protocol allows exactly one correct reply stream, so your replies must match the reference exchange's byte for byte. If they don't, the log shows the first reply that differs, what was expected, and the request it answers.
2. **Load.** The load generator sends the same seeded workload to every submission: 20,000 orders and cancels a second over 8 connections for 15 seconds, of which the first 3 are warmup. See [`loadgen/README.md`](../loadgen/README.md) for what it sends and checks. This happens **three times**, each time in a fresh container.

A submission takes about a minute in all.

To run the correctness check yourself, start your exchange and the reference exchange (`make -C reference-exchange`, then `reference-exchange/build/reference-exchange --port 9001`) and, from the repository root:

```bash
python3 -m pipeline.replay --port 9000 --against 9001
```

Restart both before each comparison: resting orders outlive their session, so a second replay meets a different book.

### Scoring

- A submission **fails** if its replies to the correctness sequence differ from the reference exchange's, or if, in any of the three load runs, a reply breaks the protocol.
- It also fails if the exchange exits, runs out of memory, or never accepts a connection.
- A submission that passes is **scored** by its p99 order latency, measured from when each order was scheduled to be sent until its acknowledgement. Lower is better.
- Of the three runs, the one with the lowest p99 counts, and all three are shown (`runs_p99_us`). Interference from the rest of the machine only ever adds latency, so the fastest run is the fairest measure of your program. A single run's p99 varied tenfold between runs of the same program.
- Your **latest** scored submission is the one ranked.
- You may have one submission waiting or running at a time.
- Uploading exactly the same archive again returns the earlier result instead of running it again. The exception is a run that failed through the platform's fault (stage `platform`): that one is run again.

### Statuses

A submission moves `queued` → `building` → `running` → `scored` or `failed`. A failed one has:

- `stage`: `build`, `correctness`, `load` or `platform`, the last meaning the platform's fault rather than yours;
- `reason`: one line;
- `log`: the last part of the compiler output, your program's output, the first reply that differs from the reference, or examples of wrong replies under load.

## Using the API

```bash
# Submit (202 with the new record; 200 with the old one for an identical upload)
curl -F contestant_id=alice -F file=@my-exchange.zip http://localhost:8000/api/v1/submissions

# Status, results, or the reason it failed; queue_position while it waits
curl http://localhost:8000/api/v1/submissions/<id>

# Ranking
curl http://localhost:8000/api/v1/leaderboard
```

Refused uploads get a 400 with the reason. The API also answers 413 for an archive over 1 MiB, and 409 while the contestant's previous submission is unfinished.

## Running the runner

The API (in Docker Compose) only queues submissions. The runner builds and runs them, and needs Docker, so it runs on the host:

```bash
pip install -r pipeline/requirements.txt
docker compose up -d redis api
python3 -m pipeline.runner --redis redis://localhost:6379/0
```

On start, the runner:

1. builds its images (builder, load generator, reference exchange) and fetches `python:3.12-slim` for the replay, which takes a few minutes the first time;
2. removes any containers a previous runner left behind;
3. puts a submission that was mid-run when a runner stopped back at the front of the queue.

Only one runner may run at a time; a second one exits. Stop it with Ctrl-C or SIGTERM: the containers of the current run are removed, and that submission is run again on the next start.

`python3 -m pipeline.runner --help` lists the settings. The defaults are those described above. The cores used by the exchange (`--exchange-cpus 2,3`) and by the load generator (`--loadgen-cpus 4,5`) must exist and must not overlap.

Measurements are steadier on a quiet machine. Keep other heavy work off those cores, and if you can, set the CPU frequency governor to `performance`.

If Redis is published on a port other than 6379 (`REDIS_HOST_PORT` in Compose), pass that port in `--redis`.

## Tests

```bash
pip install -r pipeline/requirements.txt httpx pytest
pytest pipeline/tests
```

The archive, queue and API tests use a private `redis-server`. They are skipped if it is not installed.

`test_replay.py` runs the replay against reference exchanges built on this machine: two fresh ones give identical bytes, every reject reason occurs, and differences are described.

`test_runner.py` does real builds and runs in Docker, one for each way a submission can pass or fail, and takes about two minutes. It is skipped when Docker is not available. It checks that:

- all three build styles work;
- compile errors and slow builds are reported;
- neither the build nor the exchange can reach the network;
- an exchange that crashes, never listens, exits at once, uses too much memory or sends wrong replies fails at the right stage with the right reason, and leaves no containers behind;
- reversed time priority, which the load generator's checks cannot see, is caught by the replay;
- faults that only appear with several connections open are caught by the load test.

## Limits

- **Isolation is Docker's, not a virtual machine's.** No network, no capabilities, an unprivileged user, a read-only filesystem and resource limits narrow what a submission can do, but they share the host's kernel. This suits a contest among known participants, not arbitrary code from the internet.
- **Upload size.** The API refuses archives over 1 MiB, but the web server receives a larger body before the check runs. A reverse proxy limit would stop it earlier.
- **Storage.** Uploads are kept in Redis (at most 1 MiB each) so the API and the runner share no files. Nothing is deleted automatically.
- **Correctness covers one session exactly, and many sessions by consistency only.** The replay pins down every rule over a single connection. With several connections the correct output is not unique, so the load test checks each reply for consistency (D-26) instead of against an answer. Behaviour only reachable with several sessions, such as orders outliving a closed session, is not compared with the reference.
