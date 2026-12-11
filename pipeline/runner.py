"""Runs queued exchange submissions one at a time: build, start, load test, score.

It starts containers with the docker CLI, so it runs on the host, next to Docker:
    python3 -m pipeline.runner --redis redis://localhost:6379/0

Every step is an ordinary `docker run` with fixed limits, and each is described
where it happens. Only one runner may run at a time; a second one exits.
"""
import argparse
import dataclasses
import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path

from pipeline import archive, store

REPO_ROOT = Path(__file__).resolve().parents[1]
LABEL = "trade-plat.pipeline"   # on every container the runner starts, for cleanup
LOG_LIMIT = 4000                # characters of build or exchange output kept in a record


@dataclasses.dataclass
class Settings:
    builder_image: str = "trade-plat/exchange-builder"
    loadgen_image: str = "trade-plat/loadgen"
    build_timeout: float = 300       # seconds
    build_memory: str = "2g"
    build_cpus: str = "4"
    exchange_memory: str = "1g"
    # Separate cores for the exchange and the load generator, so they never
    # compete and every submission is measured on the same footing.
    exchange_cpus: str = "2,3"
    loadgen_cpus: str = "4,5"
    start_timeout: float = 10        # seconds for the exchange to accept a connection
    # The workload. The seed is fixed, so every submission gets the same orders.
    rate: float = 20000              # requests per second
    sessions: int = 8
    threads: int = 2
    duration: float = 15             # seconds, warmup included
    warmup: float = 3
    seed: int = 1
    # Interference from the rest of the machine (other processes, CPU frequency
    # changes) only ever adds latency, so of several runs the fastest is closest
    # to what the exchange itself can do. Every run must pass.
    runs: int = 3
    work_root: str = None            # where submissions are unpacked; None = the system temp dir


@dataclasses.dataclass
class Outcome:
    status: str                      # store.SCORED or store.FAILED
    stage: str = ""                  # where it failed: build, run or platform
    reason: str = ""
    log: str = ""
    results: dict = dataclasses.field(default_factory=dict)

    def fields(self):
        """The outcome as the flat strings a Redis hash holds."""
        values = {"stage": self.stage, "reason": self.reason, "log": self.log}
        values.update({k: str(v) for k, v in self.results.items()})
        return values


def failed(stage, reason, log=""):
    return Outcome(store.FAILED, stage, reason, tail(log))


def tail(text):
    return text if len(text) <= LOG_LIMIT else "...\n" + text[-LOG_LIMIT:]


def docker(*args, timeout=60):
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)


def remove_container(name):
    docker("rm", "-f", name)


def build_images(s):
    """Builds the builder and load generator images (cached after the first time)."""
    for tag, dockerfile in ((s.builder_image, "pipeline/builder.Dockerfile"), (s.loadgen_image, "loadgen/Dockerfile")):
        p = docker("build", "-q", "-t", tag, "-f", str(REPO_ROOT / dockerfile), str(REPO_ROOT), timeout=900)
        if p.returncode != 0:
            raise RuntimeError(f"building {tag} failed:\n{p.stderr}")


def build(work, sid, s):
    """Compiles work/src into work/out/exchange. Returns an Outcome only on failure."""
    name = f"tp-build-{sid}"
    command = [
        "run", "--rm", "--name", name, "--label", LABEL,
        "--network", "none",                              # a build cannot download anything
        "--user", f"{os.getuid()}:{os.getgid()}",         # files it writes stay removable by the runner
        "--memory", s.build_memory, "--memory-swap", s.build_memory,
        "--cpus", s.build_cpus, "--pids-limit", "512",
        "--read-only", "--tmpfs", "/tmp:size=512m", "-e", "HOME=/tmp",
        "-v", f"{work}:/work",
        s.builder_image, "build-exchange",
    ]
    try:
        p = docker(*command, timeout=s.build_timeout)
    except subprocess.TimeoutExpired:
        remove_container(name)   # the timeout stops the docker client, not the container
        return failed("build", f"the build took longer than {s.build_timeout:g} s")
    if p.returncode != 0:
        return failed("build", "the build failed", p.stdout + p.stderr)
    binary = work / "out" / "exchange"
    if not binary.is_file():
        return failed("build", "the build did not produce an exchange program", p.stdout)
    # The exchange runs as an unprivileged user that is not the owner.
    (work / "out").chmod(0o755)
    binary.chmod(0o755)
    return None


def container_state(name):
    p = docker("inspect", "-f", "{{json .State}}", name)
    return json.loads(p.stdout) if p.returncode == 0 else {}


def run(work, sid, s):
    """Starts the built exchange, load tests it, and turns the report into an Outcome."""
    exchange = f"tp-exchange-{sid}"
    loadgen = f"tp-loadgen-{sid}"
    try:
        p = docker(
            "run", "-d", "--name", exchange, "--label", LABEL,
            "--network", "none",                          # loopback only: no internet, no other containers
            "--cpuset-cpus", s.exchange_cpus,
            "--memory", s.exchange_memory, "--memory-swap", s.exchange_memory,
            "--pids-limit", "64",
            "--read-only", "--tmpfs", "/tmp:size=64m",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", "10001:10001",
            "-v", f"{work / 'out'}:/submission:ro",
            s.builder_image, "/submission/exchange",
        )
        if p.returncode != 0:
            # For example a build that produced something that is not a program.
            return failed("run", "could not start the exchange", p.stderr)

        # The load generator joins the exchange's network namespace, so it reaches
        # port 9000 on the shared loopback while the exchange stays cut off from
        # everything else. It retries its first connection for start_timeout
        # seconds, which is the wait for the exchange to come up.
        load_timeout = s.start_timeout + s.duration + 60
        try:
            load = docker(
                "run", "--rm", "--name", loadgen, "--label", LABEL,
                "--network", f"container:{exchange}",
                "--cpuset-cpus", s.loadgen_cpus,
                s.loadgen_image,
                "--host", "127.0.0.1", "--port", "9000",
                "--rate", str(s.rate), "--sessions", str(s.sessions), "--threads", str(s.threads),
                "--duration", str(s.duration), "--warmup", str(s.warmup), "--seed", str(s.seed),
                "--connect-timeout", str(s.start_timeout),
                timeout=load_timeout,
            )
        except subprocess.TimeoutExpired:
            return failed("run", f"the load test did not finish within {load_timeout:g} s")

        try:
            report = json.loads(load.stdout)   # absent if it never got as far as a report
        except json.JSONDecodeError:
            report = None
        state = container_state(exchange)
        exchange_log = docker("logs", "--tail", "40", exchange).stdout

        if state.get("OOMKilled"):
            return failed("run", f"the exchange used more than {s.exchange_memory} of memory and was killed", exchange_log)
        if not state.get("Running"):
            when = "before accepting connections" if report is None else "during the load test"
            return failed("run", f"the exchange exited with code {state.get('ExitCode')} {when}", exchange_log)
        if report is None:
            if load.returncode == 2:
                return failed("run", f"nothing accepted connections on port 9000 within {s.start_timeout:g} s",
                              exchange_log)
            return failed("platform", f"the load generator failed (exit {load.returncode})", load.stderr)
        if not report["passed"]:
            count = sum(report["violations"].values())
            return failed("run", f"{count} errors in the exchange's replies",
                          "\n".join(report["violation_examples"]))

        latency = report["order_latency"]
        return Outcome(store.SCORED, results={
            "p50_us": latency["p50_us"],
            "p90_us": latency["p90_us"],
            "p99_us": latency["p99_us"],
            "p999_us": latency["p999_us"],
            "max_us": latency["max_us"],
            "measured_rate": report["measured_rate"],
            "orders": report["counts"]["orders"],
            "trades": report["counts"]["trades"],
        })
    finally:
        remove_container(loadgen)
        remove_container(exchange)


def evaluate(source, sid, s, on_running=lambda: None):
    """Builds and measures one submission from its zip. Never leaves files behind."""
    work = Path(tempfile.mkdtemp(prefix=f"exchange-{sid}-", dir=s.work_root))
    try:
        (work / "out").mkdir()
        try:
            archive.unpack(source, work / "src")
        except archive.ArchiveError as e:
            return failed("build", str(e))
        outcome = build(work, sid, s)
        if outcome is not None:
            return outcome
        on_running()
        best = None
        p99s = []
        for _ in range(s.runs):
            outcome = run(work, sid, s)   # a fresh container each time, so runs are independent
            if outcome.status != store.SCORED:
                return outcome
            p99s.append(outcome.results["p99_us"])
            if best is None or outcome.results["p99_us"] < best.results["p99_us"]:
                best = outcome
        best.results["runs_p99_us"] = " ".join(f"{p:g}" for p in p99s)
        return best
    finally:
        shutil.rmtree(work, ignore_errors=True)


def process_one(r, s, wait=5):
    """Takes the next queued submission, if one arrives within `wait` seconds, and runs it."""
    sid = store.take_next(r, wait)
    if sid is None:
        return None
    store.set_status(r, sid, store.BUILDING)
    print(f"runner: {sid}: building", flush=True)
    try:
        outcome = evaluate(store.source(r, sid), sid, s,
                           on_running=lambda: store.set_status(r, sid, store.RUNNING))
    except Exception as e:
        # A fault of the platform's, not the submission's: record it and carry on.
        traceback.print_exc()
        outcome = failed("platform", f"internal error: {e}")
    store.finish(r, sid, outcome.status, outcome.fields())
    print(f"runner: {sid}: {outcome.status} {outcome.reason}".rstrip(), flush=True)
    return sid


def parse_args(argv):
    defaults = Settings()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--redis", default=os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    parser.add_argument("--lock-file", default=os.path.join(tempfile.gettempdir(), "trade-plat-runner.lock"))
    for field in dataclasses.fields(Settings):
        value = getattr(defaults, field.name)
        kind = type(value) if value is not None else str
        parser.add_argument("--" + field.name.replace("_", "-"), type=kind, default=value)
    args = parser.parse_args(argv)
    settings = Settings(**{f.name: getattr(args, f.name) for f in dataclasses.fields(Settings)})
    return args, settings


def check_settings(s):
    """Fails early on settings that would fail every run, such as a core that does not exist."""
    if s.runs < 1:
        sys.exit("runner: --runs must be at least 1")
    for option, cores in (("--exchange-cpus", s.exchange_cpus), ("--loadgen-cpus", s.loadgen_cpus)):
        for core in cores.split(","):
            if not core.isdigit() or int(core) >= os.cpu_count():
                sys.exit(f"runner: {option} {cores}: give comma-separated core numbers below {os.cpu_count()}")
    if set(s.exchange_cpus.split(",")) & set(s.loadgen_cpus.split(",")):
        sys.exit("runner: the exchange and the load generator must not share cores")


def main(argv=None):
    args, s = parse_args(argv)
    check_settings(s)

    # One runner at a time: two would share cores, and the second's recovery
    # step would requeue the first one's running job. The lock is released when
    # the process exits, however it exits.
    lock = open(args.lock_file, "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"runner: another runner holds {args.lock_file}")

    # On SIGTERM, unwind normally so the current run's containers are removed;
    # its id stays in the running list and is requeued on the next start.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    print("runner: building images", flush=True)
    build_images(s)
    leftovers = docker("ps", "-aq", "--filter", f"label={LABEL}").stdout.split()
    if leftovers:
        docker("rm", "-f", *leftovers)
    r = store.connect(args.redis)
    for sid in store.requeue_interrupted(r):
        print(f"runner: {sid}: requeued after an interrupted run", flush=True)
    print("runner: waiting for submissions", flush=True)
    while True:
        process_one(r, s)


if __name__ == "__main__":
    main()
