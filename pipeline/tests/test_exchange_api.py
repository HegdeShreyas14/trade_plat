"""The API's exchange submission endpoints, against a real (throwaway) Redis."""
import pytest

from conftest import make_zip
from pipeline import archive, store

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from telemetry import api  # noqa: E402

GOOD = make_zip({"main.cpp": "int main() { return 0; }\n"})


@pytest.fixture
def client(r, monkeypatch):
    monkeypatch.setattr(api, "exchange_redis", r)
    return TestClient(api.app)


def upload(client, data, contestant="alice"):
    return client.post("/api/v1/exchange/submissions",
                       data={"contestant_id": contestant},
                       files={"file": ("exchange.zip", data, "application/zip")})


def test_upload_queues_a_submission(client, r):
    response = upload(client, GOOD)
    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "queued" and body["contestant"] == "alice" and body["queue_position"] == 0
    assert store.source(r, body["id"]) == GOOD

    status = client.get(f"/api/v1/exchange/submissions/{body['id']}")
    assert status.status_code == 200 and status.json()["id"] == body["id"]


def test_the_same_upload_again_returns_200_and_the_same_id(client):
    first = upload(client, GOOD).json()["id"]
    again = upload(client, GOOD)
    assert again.status_code == 200 and again.json()["id"] == first


def test_a_second_upload_while_one_is_unfinished_is_refused(client):
    first = upload(client, GOOD).json()["id"]
    response = upload(client, make_zip({"main.cpp": "int main() { return 1; }\n"}))
    assert response.status_code == 409 and first in response.json()["detail"]


def test_a_bad_archive_is_refused_with_the_reason(client, r):
    response = upload(client, make_zip({"../escape.cpp": ""}))
    assert response.status_code == 400 and "names may only use" in response.json()["detail"]
    assert r.llen(store.QUEUE) == 0


def test_an_oversized_upload_is_refused(client):
    response = upload(client, b"x" * (archive.MAX_UPLOAD_BYTES + 1))
    assert response.status_code == 413


@pytest.mark.parametrize("contestant", ["../x", "", "a" * 65, "-x"])
def test_bad_contestant_names_are_refused(client, contestant):
    assert upload(client, GOOD, contestant).status_code in (400, 422)


@pytest.mark.parametrize("sid", ["0123456789abcdef", "nothex", "../../etc"])
def test_unknown_submission_is_404(client, sid):
    assert client.get(f"/api/v1/exchange/submissions/{sid}").status_code == 404


def test_leaderboard_lists_scored_runs(client, r):
    sid = upload(client, GOOD).json()["id"]
    store.take_next(r, 1)
    store.finish(r, sid, store.SCORED, {"p50_us": "30", "p90_us": "40", "p99_us": "60", "p999_us": "90",
                                        "max_us": "120", "measured_rate": "20000", "orders": "1000", "trades": "300"})
    rows = client.get("/api/v1/exchange/leaderboard").json()
    assert [(row["rank"], row["contestant"], row["p99_us"]) for row in rows] == [(1, "alice", 60.0)]
