"""The HTTP side of the pipeline: accepts submissions and reports on them.

    uvicorn pipeline.api:app --host 0.0.0.0 --port 8000

It only checks and queues uploads; pipeline/runner.py builds and measures
them. Both share the records in Redis (pipeline/store.py).
"""
import os
import re

from fastapi import FastAPI, File, Form, HTTPException, Response, UploadFile
from fastapi.middleware.cors import CORSMiddleware

from pipeline import archive, store

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# A contestant name is stored in Redis keys and shown on the leaderboard.
# Must start alphanumeric, so it can't be "-" or ".".
CONTESTANT_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
SUBMISSION_ID_PATTERN = re.compile(r"[0-9a-f]{16}")

app = FastAPI(title="Exchange submissions")

# The leaderboard page is served from another port, so the browser needs
# permission to call this API from it.
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "POST"], allow_headers=["*"])

# A plain (not asyncio) client: the endpoints are ordinary functions, which
# FastAPI runs in a thread pool.
redis_client = store.connect(REDIS_URL)


@app.post("/api/v1/submissions", status_code=202)
def submit(response: Response, file: UploadFile = File(...), contestant_id: str = Form(...)):
    """Accepts an exchange's source as a zip and queues it to be built and measured.

    Returns 202 with the new record, or 200 with the existing one if the same
    contestant uploads the same bytes again.
    """
    if not CONTESTANT_PATTERN.fullmatch(contestant_id):
        raise HTTPException(
            status_code=400,
            detail="Contestant name must be 1-64 characters of letters, digits, '-' or '_', starting with a letter or digit.",
        )
    # Read one byte past the limit, so a larger upload is seen without reading all of it.
    data = file.file.read(archive.MAX_UPLOAD_BYTES + 1)
    if len(data) > archive.MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail=f"The archive is larger than {archive.MAX_UPLOAD_BYTES // 1024} KiB.")
    try:
        archive.check(data)
    except archive.ArchiveError as e:
        raise HTTPException(status_code=400, detail=f"Archive refused: {e}.")
    try:
        sid, created = store.submit(redis_client, contestant_id, data)
    except store.Busy as busy:
        raise HTTPException(
            status_code=409,
            detail=f"Submission {busy.submission_id} has not finished yet; upload again once it has.",
        )
    if not created:
        response.status_code = 200
    return submission(sid)


@app.get("/api/v1/submissions/{sid}")
def submission(sid: str):
    """A submission's status, and its results or the reason it failed."""
    record = store.get(redis_client, sid) if SUBMISSION_ID_PATTERN.fullmatch(sid) else None
    if record is None:
        raise HTTPException(status_code=404, detail="No such submission.")
    position = store.queue_position(redis_client, sid)
    if position is not None:
        record["queue_position"] = position
    return record


@app.get("/api/v1/leaderboard")
def leaderboard():
    """Each contestant's latest scored exchange, ranked by p99 order latency."""
    return store.leaderboard(redis_client)
