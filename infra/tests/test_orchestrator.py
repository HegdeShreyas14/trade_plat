"""Tests for BenchmarkOrchestrator's interaction with the Kubernetes API.

The Kubernetes API is replaced with an in-memory fake, so no cluster is needed.
Run from the repo root:
    pip install -r infra/requirements.txt pytest
    pytest infra/tests
"""
import sys
from pathlib import Path

import pytest
from kubernetes import client
from kubernetes.client.rest import ApiException

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import orchestrator  # noqa: E402


class FakeCore:
    """Just enough of CoreV1Api for pod lifecycle calls. No pod exists initially."""

    def __init__(self):
        self.created = []

    def delete_namespaced_pod(self, name, namespace, **kwargs):
        raise ApiException(status=404)

    def read_namespaced_pod(self, name, namespace):
        raise ApiException(status=404)

    def create_namespaced_pod(self, namespace, body):
        self.created.append((namespace, body))


@pytest.fixture
def orch():
    o = orchestrator.BenchmarkOrchestrator(namespace="test-ns")
    o.client = client
    o.ApiException = ApiException
    o.core = FakeCore()
    return o


def pod_env(pod):
    return {var.name: var.value for var in pod.spec.containers[0].env}


def test_contestant_pod_is_told_how_long_to_trade(orch):
    orch.spawn_contestant_sandbox_pod("contestant-agent:alice", duration=45)

    (namespace, pod), = orch.core.created
    assert namespace == "test-ns"
    env = pod_env(pod)
    assert env["EVALUATION_DURATION_SECONDS"] == "45"
    assert env["CONTESTANT_ID"] == "alice"


def test_cli_namespace_and_repo_root_reach_the_orchestrator(monkeypatch):
    # main() used to build BenchmarkOrchestrator() with defaults, so both flags
    # were parsed and then silently ignored.
    seen = {}

    def fake_run(self, args):
        seen["namespace"] = self.namespace
        seen["repo_root"] = self.repo_root

    monkeypatch.setattr(orchestrator.BenchmarkOrchestrator, "run", fake_run)
    monkeypatch.setattr(sys, "argv", ["orchestrator.py", "--sub-id", "alice",
                                      "--namespace", "custom-ns", "--repo-root", "/srv/platform"])
    orchestrator.main()

    assert seen == {"namespace": "custom-ns", "repo_root": "/srv/platform"}


class StuckPodCore(FakeCore):
    """The pod accepts the delete but never goes away, or reads fail outright.

    Counts reads and bails out after a large number, so a regression shows up as
    a test failure rather than a hung test run.
    """

    def __init__(self, read_error=None):
        super().__init__()
        self.read_error = read_error
        self.reads = 0

    def delete_namespaced_pod(self, name, namespace, **kwargs):
        return None

    def read_namespaced_pod(self, name, namespace):
        self.reads += 1
        if self.reads > 10_000:
            raise RuntimeError("delete_old_sandbox_pod is polling without end")
        if self.read_error is not None:
            raise self.read_error
        return object()


@pytest.fixture
def no_sleep(monkeypatch):
    """Replace real waiting with a fake clock that sleep() advances."""
    now = [0.0]

    def sleep(seconds):
        now[0] += seconds

    monkeypatch.setattr(orchestrator.time, "sleep", sleep)
    monkeypatch.setattr(orchestrator.time, "monotonic", lambda: now[0])


def test_waiting_for_a_stuck_pod_gives_up_at_the_deadline(orch, no_sleep):
    orch.core = StuckPodCore()
    with pytest.raises(TimeoutError):
        orch.delete_old_sandbox_pod(wait=True, timeout=5)
    # Polled about once per second of the timeout, not in a tight loop.
    assert orch.core.reads <= 7


def test_api_errors_while_waiting_are_raised_not_retried(orch, no_sleep):
    orch.core = StuckPodCore(read_error=ApiException(status=403))
    with pytest.raises(ApiException) as excinfo:
        orch.delete_old_sandbox_pod(wait=True, timeout=60)
    assert excinfo.value.status == 403
    assert orch.core.reads == 1


def test_waiting_returns_once_the_pod_is_gone(orch, no_sleep):
    class GoneAfterTwoReads(StuckPodCore):
        def read_namespaced_pod(self, name, namespace):
            self.reads += 1
            if self.reads >= 3:
                raise ApiException(status=404)
            return object()

    orch.core = GoneAfterTwoReads()
    orch.delete_old_sandbox_pod(wait=True, timeout=60)
    assert orch.core.reads == 3
