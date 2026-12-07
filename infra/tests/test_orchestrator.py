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
