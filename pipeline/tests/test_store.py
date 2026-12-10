"""The queue and the leaderboard, against a real (throwaway) Redis."""
import pytest

from conftest import make_zip
from pipeline import store

ZIP_A = make_zip({"main.cpp": "int main() { return 0; }\n"})
ZIP_B = make_zip({"main.cpp": "int main() { return 1; }\n"})


def scored(p99, **extra):
    fields = {"p50_us": 10, "p90_us": 20, "p99_us": p99, "p999_us": p99 * 2, "max_us": p99 * 3,
              "measured_rate": 20000, "orders": 1000, "trades": 400}
    fields.update(extra)
    return {k: str(v) for k, v in fields.items()}


def test_submit_records_and_queues(r):
    sid, created = store.submit(r, "alice", ZIP_A)
    assert created
    record = store.get(r, sid)
    assert record["status"] == store.QUEUED and record["contestant"] == "alice"
    assert store.source(r, sid) == ZIP_A
    assert store.queue_position(r, sid) == 0


def test_the_same_upload_again_returns_the_existing_record(r):
    sid, _ = store.submit(r, "alice", ZIP_A)
    assert store.submit(r, "alice", ZIP_A) == (sid, False)
    assert r.llen(store.QUEUE) == 1


def test_the_same_upload_is_queued_again_after_a_platform_fault(r):
    sid, _ = store.submit(r, "alice", ZIP_A)
    store.take_next(r, 1)
    store.finish(r, sid, store.FAILED, {"stage": "platform", "reason": "internal error: docker is down"})
    assert store.submit(r, "alice", ZIP_A) == (sid, True)
    record = store.get(r, sid)
    assert record["status"] == store.QUEUED and "reason" not in record and "stage" not in record
    assert store.take_next(r, 1) == sid

    store.finish(r, sid, store.FAILED, {"stage": "build", "reason": "the build failed"})
    assert store.submit(r, "alice", ZIP_A) == (sid, False)   # the contestant's own fault: no re-run


def test_a_second_upload_waits_for_the_first_to_finish(r):
    sid, _ = store.submit(r, "alice", ZIP_A)
    with pytest.raises(store.Busy) as busy:
        store.submit(r, "alice", ZIP_B)
    assert busy.value.submission_id == sid
    assert store.submit(r, "bob", ZIP_B)[1]  # other contestants are unaffected

    assert store.take_next(r, 1) == sid
    store.finish(r, sid, store.FAILED, {"stage": "build", "reason": "the build failed"})
    assert store.submit(r, "alice", ZIP_B)[1]


def test_queue_is_first_in_first_out(r):
    first, _ = store.submit(r, "alice", ZIP_A)
    second, _ = store.submit(r, "bob", ZIP_A)
    assert store.queue_position(r, second) == 1
    assert store.take_next(r, 1) == first
    assert store.queue_position(r, first) is None
    assert store.take_next(r, 1) == second
    assert store.take_next(r, 0.1) is None


def test_finish_records_the_outcome_and_clears_the_running_list(r):
    sid, _ = store.submit(r, "alice", ZIP_A)
    store.take_next(r, 1)
    assert r.lrange(store.IN_PROGRESS, 0, -1) == [sid.encode()]
    store.finish(r, sid, store.SCORED, scored(55.0))
    record = store.get(r, sid)
    assert record["status"] == store.SCORED and record["p99_us"] == "55.0"
    assert r.llen(store.IN_PROGRESS) == 0
    assert not r.exists(store.active_key("alice"))


def test_an_interrupted_run_goes_back_to_the_front_of_the_queue(r):
    interrupted, _ = store.submit(r, "alice", ZIP_A)
    waiting, _ = store.submit(r, "bob", ZIP_A)
    assert store.take_next(r, 1) == interrupted
    store.set_status(r, interrupted, store.RUNNING)
    # The runner dies here. On its next start:
    assert store.requeue_interrupted(r) == [interrupted]
    assert store.get(r, interrupted)["status"] == store.QUEUED
    assert store.take_next(r, 1) == interrupted
    assert store.take_next(r, 1) == waiting


def test_leaderboard_ranks_by_p99_and_counts_the_latest_scored_run(r):
    for contestant, data, p99 in (("alice", ZIP_A, 80.0), ("bob", ZIP_A, 50.0)):
        sid, _ = store.submit(r, contestant, data)
        store.take_next(r, 1)
        store.finish(r, sid, store.SCORED, scored(p99))
    assert [row["contestant"] for row in store.leaderboard(r)] == ["bob", "alice"]

    # Alice's next run is slower; the latest one counts, so she stays second.
    newer, _ = store.submit(r, "alice", ZIP_B)
    store.take_next(r, 1)
    store.finish(r, newer, store.SCORED, scored(90.0))
    rows = store.leaderboard(r)
    assert [(row["rank"], row["contestant"], row["p99_us"]) for row in rows] == [(1, "bob", 50.0), (2, "alice", 90.0)]
    assert rows[1]["submission"] == newer


def test_a_failed_run_leaves_the_leaderboard_alone(r):
    sid, _ = store.submit(r, "alice", ZIP_A)
    store.take_next(r, 1)
    store.finish(r, sid, store.FAILED, {"stage": "run", "reason": "3 errors in the exchange's replies"})
    assert store.leaderboard(r) == []


def test_waiting_for_a_job_longer_than_five_seconds_does_not_time_out(r):
    # redis-py 8 times reads out after 5 s unless told otherwise, which would
    # crash the runner whenever the queue stayed empty for its 5 s wait.
    assert store.take_next(r, 6) is None
