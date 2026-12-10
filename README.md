
# High-Frequency Trading (HFT) Market Simulator & Sandbox Platform

[![React](https://img.shields.io/badge/React-18-blue.svg?style=for-the-badge&logo=react)](#)
[![Vite](https://img.shields.io/badge/Vite-5-646CFF.svg?style=for-the-badge&logo=vite)](#)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB.svg?style=for-the-badge&logo=python)](#)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.x-009688.svg?style=for-the-badge&logo=fastapi)](#)
[![C++](https://img.shields.io/badge/C++-17-00599C.svg?style=for-the-badge&logo=c%2B%2B)](#)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-Minikube-326CE5.svg?style=for-the-badge&logo=kubernetes)](#)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-Distributed-000000.svg?style=for-the-badge&logo=apachekafka)](#)

The HFT Market Simulator is a platform for trading competitions. A contestant uploads a trading bot; the platform builds it into a container, runs it in a Kubernetes sandbox against a C++ matching engine, and scores the trades the engine reports on a live leaderboard.

The platform is being reworked so that contestants submit the exchange instead of a bot; see [Where this is heading](#where-this-is-heading).

The baseline engine measures a median P50 of 3.56 µs and P99 of 16.62 µs of engine-internal matching latency at about 7,760 trades/s; see `results/` for the full benchmark. Every percentile in that run is a multiple of 1.19 µs, the tick of the system clock on the machine that ran it, so treat figures under about 10 µs as approximate.

---

## Architecture Overview

The matching engine publishes every trade to Kafka. A separate scoring engine consumes those trades, checks them, and writes rolling throughput, latency and correctness figures to Redis. The FastAPI service serves those figures to the React leaderboard over Server-Sent Events, and accepts uploads. The orchestrator builds an uploaded bot into an image and runs it as a pod in Minikube, from where it sends orders to the engine.

```mermaid
graph TD
    UI[React leaderboard] <-->|SSE, port 8000| API[FastAPI service]
    API -->|reads scores| Redis[(Redis)]
    Orch[Orchestrator, on the host] -->|docker build, create pod| K8s[Minikube namespace evaluation-sandbox]
    K8s --> Bot[Contestant bot pod]
    Bot -->|WebSocket orders, port 8080| Engine[C++ matching engine]
    Engine -->|trade events| Kafka[[Kafka]]
    Kafka --> Scoring[Scoring engine]
    Scoring -->|scores| Redis
```

## How the Sandbox Works

`infra/orchestrator.py` looks at the files in a submission and picks a Dockerfile template: Rust, Go, Python, or C++ as the fallback. It builds the image with `docker build` on the host, inside Minikube's Docker daemon, and then runs it as a pod in the `evaluation-sandbox` namespace:

- The pod runs as a non-root user (UID 10002), with all Linux capabilities dropped, privilege escalation disabled, the runtime's default seccomp profile, and no service account token.
- A NetworkPolicy allows the pod outbound connections on TCP port 8080 only, to any address, because the engine runs on the host. The pod reaches it through `EXCHANGE_HOST` (default `10.0.2.2`, the host as seen from VM-based Minikube drivers).
- The pod is told how long the evaluation lasts through `EVALUATION_DURATION_SECONDS`, and the orchestrator waits for it to finish.

Limits to be aware of:

- **NetworkPolicy is only enforced if the cluster's network plugin supports it.** Minikube's default plugin does not, so start it with `--cni=calico` (see Setup).
- **The build itself is not sandboxed.** `docker build` runs the submission's build steps with network access.
- **Only Python bots are supported in practice.** The SDK (`sample_bot/sandbox_sdk.py`) is Python only. The Go and Rust templates are untested, and the C++ template always fails at its `COPY` steps.

## Key Features

* **Low-latency matching core:** a C++ engine behind a non-blocking `epoll` WebSocket gateway, with lock-free queues between the gateway, the matching thread and the Kafka publisher.
* **Correctness checks:** the scoring engine checks every trade's sequence, price priority and timestamps, and marks a contestant failed on any violation.
* **Live leaderboard:** score, trades per second, P50/P90/P99 latency and correctness per contestant, streamed over SSE, with light and dark themes.

## Where this is heading

Contestants will write the **exchange**, not a trading bot. A submission will be a C++ matching engine that listens on TCP port 9000 and speaks a fixed binary protocol. The platform's own bots trade against it, and it is judged on latency, throughput and correctness. This matches how exchange-building contests are usually run, and it takes the contestant's code out of the measurement path: the platform times every order itself instead of trusting numbers an engine reports.

The plan, roughly in order:

1. **A fixed protocol.** Done: [`contract/PROTOCOL.md`](contract/PROTOCOL.md) defines it, with a C++ header and a Python version tested against the same bytes. Orders and cancels go in; acks, fills, cancel confirmations and rejects come out, with prices in integer ticks.
2. **A reference exchange.** Done: [`reference-exchange/`](reference-exchange/) implements the protocol. It serves as the correctness reference and as starter code for contestants. It is a new single-threaded program rather than the current engine, and it fixes two of that engine's problems by design: order ids from different clients colliding, and quadratic time when one order sweeps a large price level. The current engine stays until the bot flow is retired.
3. **A load generator.** Done: [`loadgen/`](loadgen/) drives an exchange on a fixed schedule, times every order from its scheduled send to its acknowledgement, and checks every reply for protocol violations. It replaces the bot fleet for exchange submissions; the bot fleet stays for the current flow.
4. **A submission pipeline.** Done: [`pipeline/`](pipeline/) takes an exchange as a zip of source code. It checks the upload, queues it in Redis, builds it in Docker with no network access, and runs it in a container that can reach nothing but the load generator. It ranks it by the best p99 latency of three load tests. Submissions run one at a time and report their status as they go: queued, building, running, scored or failed, with the reason.
5. **A correctness replay.** A fixed sequence of orders is sent over one connection to both the submission and the reference exchange, and their replies are compared byte for byte.

Until the bot flow is retired, everything above this section describes it. The exchange flow is in [`pipeline/README.md`](pipeline/README.md).

Why each part is built the way it is, and what each choice led to, is recorded in [`DECISIONS.md`](DECISIONS.md).

---

## Setup and Installation

### Prerequisites

1. **Linux host** (Ubuntu/Debian or Arch Linux)
2. **Docker Engine** and **Docker Compose** (v2)
3. **Minikube** on your `PATH`
4. **Python 3.11+** with `pip`, for the orchestrator, which runs on the host

### Startup

**Step 1: install the orchestrator's dependencies**

The orchestrator also starts a scoring engine for each evaluation, so it needs the telemetry packages as well.
```bash
git clone https://github.com/HegdeShreyas14/trade_plat.git
cd trade_plat
pip install -r infra/requirements.txt -r telemetry/requirements.txt
```

**Step 2: bring up the stack**

Run this with your normal Docker daemon, not Minikube's:
```bash
docker compose up -d
```

This builds and starts:
- Kafka and Zookeeper
- Redis
- the C++ matching engine (port 8080)
- the telemetry API (port 8000)
- the scoring engine
- the React leaderboard (port 5173)

Wait about 30 seconds for Kafka to become healthy, then open:

* **Leaderboard:** http://localhost:5173
* **API:** http://localhost:8000

If something else on the host already uses port 6379, set `REDIS_HOST_PORT` to another port before `docker compose up`.

**Step 3: start Minikube**

Calico is the network plugin here because Minikube's default one ignores NetworkPolicy, which would leave the sandbox with unrestricted network access.
```bash
minikube start --driver=docker --cni=calico
```

### Evaluating a bot

A submission is a `.zip` containing:
- `sandbox_sdk.py`: copied unchanged from `sample_bot/sandbox_sdk.py`
- `solution.py`: your code, which must define `on_market_update(market_tick, exchange)`
- `requirements.txt`: any extra pip dependencies

`on_market_update` receives a simulated market tick and an `exchange` handle. Call `exchange.submit_order("BUY" | "SELL", price, quantity)` to place orders.

The upload form on the leaderboard does not evaluate bots yet when the stack runs under Docker Compose. The API extracts the zip and starts the orchestrator inside its own container, which has no Docker CLI and no access to Minikube, so the build fails there. Until that is fixed, run the orchestrator on the host, from the repository root:

```bash
eval $(minikube docker-env)   # build contestant images where Minikube can run them
export EXCHANGE_HOST=$(minikube ssh -- ip route show default | awk '{print $3}')  # Docker driver only

mkdir -p /tmp/sandbox_uploads/alice
unzip my_bot.zip -d /tmp/sandbox_uploads/alice
python3 infra/orchestrator.py --sub-id alice --duration 30
```

The orchestrator builds the image, runs the bot for `--duration` seconds, and scores the trades it produces. Scores appear on the leaderboard as they come in. The scoring engine connects to Kafka on `localhost:9092` and Redis on `localhost:6379`. If you changed `REDIS_HOST_PORT`, set `REDIS_URL` to match.

`EXCHANGE_HOST` tells the bot pod how to reach the engine on the host. The default, `10.0.2.2`, is only correct for VM-based drivers such as VirtualBox or KVM.

### Checking service health
```bash
docker compose ps
docker compose logs matching-engine
docker compose logs scoring-engine
docker compose logs telemetry-api
```

### Running the tests

From the repository root:
```bash
pip install -r telemetry/requirements.txt -r infra/requirements.txt -r sample_bot/requirements.txt httpx pytest
pytest telemetry/tests infra/tests contract/tests pipeline/tests
make -C reference-exchange test
make -C loadgen test
python3 telemetry/scoring_engine.py --self-test

g++ -std=c++17 -I matching-engine matching-engine/tests/test_orderbook.cpp -o /tmp/test_orderbook && /tmp/test_orderbook
g++ -std=c++17 -I matching-engine matching-engine/tests/test_protocol.cpp -o /tmp/test_protocol && /tmp/test_protocol
```

The gateway and contract tests have their build commands at the top of each file. Two of the `pipeline/tests` groups need extra tools, and are skipped if those are missing: the queue and API tests need `redis-server`, and the end-to-end tests need Docker. The end-to-end tests take about a minute.

---

## API Reference

| Endpoint | Method | Description |
| --- | --- | --- |
| `/api/v1/leaderboard` | `GET` | Current scores for every contestant, read from Redis. |
| `/api/v1/leaderboard/stream` | `GET` | The same scores as a Server-Sent Events stream. |
| `/api/v1/exchange/submissions` | `POST` | Multipart form with `contestant_id` and `file` (a `.zip` of an exchange's source, at most 1 MiB). Queues it for the pipeline; see [`pipeline/README.md`](pipeline/README.md). |
| `/api/v1/exchange/submissions/{id}` | `GET` | A submission's status, and its results or the reason it failed. |
| `/api/v1/exchange/leaderboard` | `GET` | Each contestant's latest scored exchange, ranked by p99 order latency. |
| `/api/v1/submissions/upload` | `POST` | Multipart form with `contestant_id` (letters, digits, `_` and `-`, starting with a letter or digit, at most 64 characters) and `file` (a `.zip`). Extracts the zip and starts the orchestrator in the background; see Evaluating a bot for its limits under Compose. |
