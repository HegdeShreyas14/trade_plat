# Sandbox Infrastructure

Two separate things live here:

- `orchestrator.py`, which evaluates a contestant's **bot** today: it builds the bot into an image and runs it as a pod in Minikube, against the matching engine running under Docker Compose on the host.
- `k8s/`, Kubernetes manifests for running a contestant's **exchange** inside the cluster, reachable only from the platform's bot fleet. That is the layout the platform is moving towards (see "Where this is heading" in the top-level README). The orchestrator does not use these manifests.

## Evaluating a bot with the orchestrator

Install the dependencies, from the repository root. The orchestrator starts a scoring engine for each run, so it needs the telemetry packages too:

```bash
pip install -r infra/requirements.txt -r telemetry/requirements.txt
```

With the Compose stack and Minikube running, as described in the top-level README, extract a submission and run it:

```bash
eval $(minikube docker-env)
export EXCHANGE_HOST=$(minikube ssh -- ip route show default | awk '{print $3}')  # Docker driver only

mkdir -p /tmp/sandbox_uploads/alice
unzip my_bot.zip -d /tmp/sandbox_uploads/alice
python3 infra/orchestrator.py --sub-id alice --duration 30
```

One run does the following:

1. Creates the `evaluation-sandbox` namespace and a NetworkPolicy that allows the bot pod outbound traffic on TCP port 8080 only.
2. Picks a Dockerfile template from the files in `/tmp/sandbox_uploads/<sub-id>` (Rust, Go, Python, or C++ as the fallback) and builds the image with `docker build`. If that directory is missing, it builds from `--repo-root` instead.
3. Starts a scoring engine for this contestant, reading trades from Kafka on `KAFKA_BROKERS` (default `localhost:9092`) and writing scores to `REDIS_URL` (default `redis://localhost:6379/0`).
4. Runs the image as a pod. The pod is non-root, has all capabilities dropped, and is limited to 2 CPUs and 1 GiB. It reaches the engine at `ws://$EXCHANGE_HOST:8080` and stops after `EVALUATION_DURATION_SECONDS`.
5. Waits up to `--duration` + 30 seconds for the pod to finish, then stops the scoring engine and deletes the pod.

Flags:

- `--sub-id` (required): the submission to evaluate, and the contestant name on the leaderboard.
- `--duration`: seconds the bot trades for (default 30).
- `--namespace`: the namespace to use (default `evaluation-sandbox`).
- `--repo-root`: where to find `telemetry/scoring_engine.py`, and the fallback build directory (default `.`).
- `--keep-resources`: leave the pod behind for debugging.

The NetworkPolicy is only enforced if the cluster's network plugin supports it. Start Minikube with `--cni=calico`.

## The `k8s/` manifests

Build the engine image from the repository root, inside Minikube's Docker daemon so the cluster can use it without a registry:

```bash
eval $(minikube docker-env)
docker build -f matching-engine/Dockerfile -t contestant-submission:latest .
kubectl apply -k infra/k8s
```

The image is a multi-stage build. Its final stage runs as UID/GID 10001, exposes port 8080, and contains only the engine binary and the Alpine runtime libraries it needs.

The manifests provide:

- the `evaluation-sandbox` namespace, with the `restricted` Pod Security level enforced;
- a `contestant-exchange` Deployment: non-root, no privilege escalation, read-only root filesystem, all capabilities dropped, no service account token, 4 CPUs;
- a ClusterIP Service on port 8080;
- a NetworkPolicy that denies everything except ingress from pods labelled `tier=telemetry-bot-fleet` on port 8080, and egress to pods labelled `app=kafka-broker` on port 9092.

Kafka currently runs under Docker Compose, not in the cluster, so an engine deployed this way has no broker to publish to. These manifests are a starting point for the exchange-submission flow, not something the current flow runs.

## CPU pinning

The engine pins its hot threads to CPUs 1, 2 and 3. Kubernetes CPU limits alone do not guarantee which physical cores a pod gets. For stable pinning, run nodes with the Kubernetes CPU Manager `static` policy and give the pod whole-core CPU requests equal to its limits.
