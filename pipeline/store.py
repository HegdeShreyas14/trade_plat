"""Submission records, the run queue and the exchange leaderboard, kept in Redis.

Keys:
  exchange:submission:<id>      hash         the record: contestant, status, times, reason, results
  exchange:source:<id>          string       the uploaded zip
  exchange:queue                list         ids waiting to run: pushed on the left, taken from the right
  exchange:running              list         the id being run right now
  exchange:active:<contestant>  string       the id of the contestant's unfinished submission
  exchange:leaderboard          sorted set   contestant -> p99 order latency (µs) of their latest scored run
  exchange:latest:<contestant>  string       the id of that run

A submission moves queued -> building -> running -> scored or failed.

The queue is the usual reliable-queue pattern for Redis. Taking a job moves its
id from the queue to the running list in one atomic command (BLMOVE), so if the
runner dies mid-run the id is not lost: on its next start the runner moves
whatever is still in the running list back onto the queue.
"""
import time

import redis

from pipeline import archive

QUEUED, BUILDING, RUNNING, SCORED, FAILED = "queued", "building", "running", "scored", "failed"

QUEUE = "exchange:queue"
IN_PROGRESS = "exchange:running"
LEADERBOARD = "exchange:leaderboard"


def submission_key(sid):
    return f"exchange:submission:{sid}"


def source_key(sid):
    return f"exchange:source:{sid}"


def active_key(contestant):
    return f"exchange:active:{contestant}"


def latest_key(contestant):
    return f"exchange:latest:{contestant}"


# How long any one Redis command may take. It must be longer than the runner's
# wait for the next job, which blocks inside a command (BLMOVE). Without an
# explicit value, redis-py 8 gives up on any read after 5 seconds.
SOCKET_TIMEOUT = 30


def connect(url):
    # Bytes in and out: the source is binary. Text fields are decoded in get().
    return redis.Redis.from_url(url, socket_timeout=SOCKET_TIMEOUT)


class Busy(Exception):
    """The contestant already has a submission waiting or running."""

    def __init__(self, submission_id):
        super().__init__(submission_id)
        self.submission_id = submission_id


def submit(r, contestant, data):
    """Records an upload and queues it. Returns (id, True if it was queued).

    The upload must already have passed archive.check(). Each contestant may
    have one unfinished submission at a time, which stops one person from
    filling the queue; another upload meanwhile raises Busy.
    """
    sid = archive.submission_id(contestant, data)
    existing = get(r, sid)
    # The same upload again returns the existing record, unless that run failed
    # through the platform's fault; then it is queued again.
    if existing is not None and existing.get("stage") != "platform":
        return sid, False
    # SET NX is atomic, so two uploads arriving together cannot both get through.
    if not r.set(active_key(contestant), sid, nx=True):
        active = r.get(active_key(contestant)).decode()
        if active == sid:
            return sid, False  # the same upload, sent twice at once
        raise Busy(active)
    now = time.time()
    # MULTI/EXEC: the record, the source and the queue entry appear together.
    pipe = r.pipeline(transaction=True)
    pipe.delete(submission_key(sid))   # drops a failed run's fields when one is re-queued
    pipe.hset(submission_key(sid), mapping={
        "id": sid,
        "contestant": contestant,
        "status": QUEUED,
        "submitted_at": now,
        "updated_at": now,
    })
    pipe.set(source_key(sid), data)
    pipe.lpush(QUEUE, sid)
    pipe.execute()
    return sid, True


def get(r, sid):
    """The submission's record as a dict of strings, or None if there is none."""
    record = r.hgetall(submission_key(sid))
    return {k.decode(): v.decode() for k, v in record.items()} or None


def source(r, sid):
    return r.get(source_key(sid))


def queue_position(r, sid):
    """How many submissions will run before this one, or None if it is not queued."""
    ids = [i.decode() for i in r.lrange(QUEUE, 0, -1)]
    if sid not in ids:
        return None
    # Taken from the right, so everything to the right of it goes first.
    return len(ids) - 1 - ids.index(sid)


def set_status(r, sid, status):
    r.hset(submission_key(sid), mapping={"status": status, "updated_at": time.time()})


def take_next(r, timeout):
    """Waits up to timeout seconds for a queued id and marks it running."""
    if timeout >= SOCKET_TIMEOUT:
        raise ValueError(f"wait less than {SOCKET_TIMEOUT} s, or the connection times out first")
    sid = r.blmove(QUEUE, IN_PROGRESS, timeout, "RIGHT", "LEFT")
    return sid.decode() if sid is not None else None


def finish(r, sid, status, fields):
    """Records the outcome, frees the contestant to submit again, and ranks a scored run."""
    contestant = r.hget(submission_key(sid), "contestant").decode()
    pipe = r.pipeline(transaction=True)
    pipe.hset(submission_key(sid), mapping={**fields, "status": status, "updated_at": time.time()})
    pipe.lrem(IN_PROGRESS, 0, sid)
    pipe.delete(active_key(contestant))
    if status == SCORED:
        # A contestant's latest scored submission is the one that counts.
        pipe.zadd(LEADERBOARD, {contestant: float(fields["p99_us"])})
        pipe.set(latest_key(contestant), sid)
    pipe.execute()


def requeue_interrupted(r):
    """Puts runs a dead runner left behind back at the front of the queue."""
    requeued = []
    while True:
        sid = r.lmove(IN_PROGRESS, QUEUE, "RIGHT", "RIGHT")
        if sid is None:
            return requeued
        sid = sid.decode()
        set_status(r, sid, QUEUED)
        requeued.append(sid)


def leaderboard(r, limit=50):
    """Contestants ranked by p99 order latency, lowest first."""
    rows = []
    entries = r.zrange(LEADERBOARD, 0, limit - 1, withscores=True)
    for rank, (contestant, p99) in enumerate(entries, start=1):
        contestant = contestant.decode()
        sid = r.get(latest_key(contestant)).decode()
        record = get(r, sid)
        rows.append({
            "rank": rank,
            "contestant": contestant,
            "submission": sid,
            "p50_us": float(record["p50_us"]),
            "p99_us": p99,
            "p999_us": float(record["p999_us"]),
            "max_us": float(record["max_us"]),
            "measured_rate": float(record["measured_rate"]),
            "trades": int(record["trades"]),
            "scored_at": float(record["updated_at"]),
        })
    return rows
