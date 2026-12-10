#!/usr/bin/env python3
import asyncio
import json
import os
import re
import shutil
import sys
import time
import zipfile

try:
    import redis.asyncio as redis
except ImportError: 
    redis = None

try:
    from fastapi import FastAPI, UploadFile, File, Form, HTTPException
    from fastapi.middleware.cors import CORSMiddleware
    from fastapi.responses import Response, StreamingResponse
except ImportError: 
    FastAPI = None
    CORSMiddleware = None
    Response = None
    StreamingResponse = None
    UploadFile = None
    File = None
    Form = None
    HTTPException = None


REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
LEADERBOARD_KEY = os.getenv("REDIS_LEADERBOARD_KEY", "leaderboard:scores")
REDIS_CHANNEL = os.getenv("REDIS_CHANNEL", "leaderboard_updates")
TMP_UPLOAD_DIR = "/tmp/sandbox_uploads"

# contestant_id becomes a directory under TMP_UPLOAD_DIR (which is rmtree'd on
# re-upload), a Docker image tag, and a Kafka consumer group. Restricting it to
# this alphabet keeps it from escaping the upload directory via "/" or "..", and
# keeps it a valid image tag. Must start alphanumeric so it can't be "-" or ".".
CONTESTANT_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")

if FastAPI is None:
    raise RuntimeError("fastapi is not installed. Run: pip install -r telemetry/requirements.txt")
if redis is None:
    raise RuntimeError("redis is not installed. Run: pip install -r telemetry/requirements.txt")

from pipeline import archive as exchange_archive  # noqa: E402
from pipeline import store as exchange_store  # noqa: E402

# Exchange submissions use a plain (not asyncio) client: their endpoints are
# ordinary functions, which FastAPI runs in a thread pool.
exchange_redis = exchange_store.connect(REDIS_URL)
SUBMISSION_ID_PATTERN = re.compile(r"[0-9a-f]{16}")

app = FastAPI(title="HFT Sandbox Leaderboard API")

# Configure broad CORS parameters for local development workflows
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)


async def redis_client():
    return redis.Redis.from_url(REDIS_URL, decode_responses=True)


async def read_leaderboard(limit=25):
    client = await redis_client()
    try:
        rows = []
        scores = await client.zrevrange(LEADERBOARD_KEY, 0, limit - 1, withscores=True)
        for rank, (contestant_id, score) in enumerate(scores, start=1):
            meta = await client.hgetall(f"contestant:meta:{contestant_id}")
            rows.append(
                {
                    "rank": rank,
                    "id": contestant_id,
                    "score": float(score),
                    "tps": float(meta.get("tps", 0)),
                    "p50_lat_us": float(meta.get("p50_lat_us", 0)),
                    "p90_lat_us": float(meta.get("p90_lat_us", 0)),
                    "p99_lat_us": float(meta.get("p99_lat_us", 0)),
                    "correctness": meta.get("correctness", "UNKNOWN"),
                    "total_events": int(float(meta.get("total_events", 0))),
                    "last_match_id": int(float(meta.get("last_match_id", 0))),
                }
            )
        return rows
    finally:
        await client.aclose()


def sse(data, event="message"):
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"


@app.post("/api/v1/submissions/upload")
async def receive_submission(
    file: UploadFile = File(...),
    contestant_id: str = Form(...)
):
    """
    Ingests contestant ZIP archives, extracts artifacts to a dedicated staging 
    workspace, and triggers the orchestrator container pipeline out-of-band.
    """
    if not file.filename.endswith('.zip'):
        raise HTTPException(status_code=400, detail="Invalid layout footprint. Submission package must be a .zip archive.")

    if not CONTESTANT_ID_PATTERN.fullmatch(contestant_id):
        raise HTTPException(
            status_code=400,
            detail="Contestant name must be 1-64 characters of letters, digits, '-' or '_', starting with a letter or digit.",
        )

    contestant_dir = os.path.join(TMP_UPLOAD_DIR, contestant_id)
    if os.path.exists(contestant_dir):
        shutil.rmtree(contestant_dir)
    os.makedirs(contestant_dir, exist_ok=True)

    zip_file_path = os.path.join(contestant_dir, "submission.zip")

    try:
        with open(zip_file_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)

        with zipfile.ZipFile(zip_file_path, 'r') as zip_ref:
            zip_ref.extractall(contestant_dir)
            
        os.remove(zip_file_path)

        cmd_args = ["infra/orchestrator.py", "--sub-id", contestant_id]
        
        async def run_detached_orchestrator():
            print(f"[api-gateway] Launching detached sandbox build process for {contestant_id}...")
            process = await asyncio.create_subprocess_exec(
                sys.executable, *cmd_args,
                stdout=None,  
                stderr=None
            )
            await process.wait()  
            print(f"[api-gateway] Orchestration sequence completed for {contestant_id}.")

        asyncio.create_task(run_detached_orchestrator())

        return {
            "status": "QUEUED",
            "message": f"Successfully extracted submission workspace configurations for {contestant_id}. Sandbox build initiated.",
        }

    except Exception as e:
        if os.path.exists(contestant_dir):
            shutil.rmtree(contestant_dir)
        raise HTTPException(status_code=500, detail=f"Internal evaluation cluster runtime error: {str(e)}")


@app.post("/api/v1/exchange/submissions", status_code=202)
def submit_exchange(response: Response, file: UploadFile = File(...), contestant_id: str = Form(...)):
    """Accepts an exchange's source as a zip and queues it to be built and measured.

    Returns 202 with the new record, or 200 with the existing one if the same
    contestant uploads the same bytes again.
    """
    if not CONTESTANT_ID_PATTERN.fullmatch(contestant_id):
        raise HTTPException(
            status_code=400,
            detail="Contestant name must be 1-64 characters of letters, digits, '-' or '_', starting with a letter or digit.",
        )
    # Read one byte past the limit, so a larger upload is seen without reading all of it.
    data = file.file.read(exchange_archive.MAX_UPLOAD_BYTES + 1)
    if len(data) > exchange_archive.MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail=f"The archive is larger than {exchange_archive.MAX_UPLOAD_BYTES // 1024} KiB.")
    try:
        exchange_archive.check(data)
    except exchange_archive.ArchiveError as e:
        raise HTTPException(status_code=400, detail=f"Archive refused: {e}.")
    try:
        sid, created = exchange_store.submit(exchange_redis, contestant_id, data)
    except exchange_store.Busy as busy:
        raise HTTPException(
            status_code=409,
            detail=f"Submission {busy.submission_id} has not finished yet; upload again once it has.",
        )
    if not created:
        response.status_code = 200
    return exchange_submission(sid)


@app.get("/api/v1/exchange/submissions/{sid}")
def exchange_submission(sid: str):
    """A submission's status, and its results or the reason it failed."""
    record = exchange_store.get(exchange_redis, sid) if SUBMISSION_ID_PATTERN.fullmatch(sid) else None
    if record is None:
        raise HTTPException(status_code=404, detail="No such submission.")
    position = exchange_store.queue_position(exchange_redis, sid)
    if position is not None:
        record["queue_position"] = position
    return record


@app.get("/api/v1/exchange/leaderboard")
def exchange_leaderboard():
    """Each contestant's latest scored exchange, ranked by p99 order latency."""
    return exchange_store.leaderboard(exchange_redis)


@app.get("/api/v1/leaderboard")
async def leaderboard():
    return await read_leaderboard()


@app.get("/api/v1/leaderboard/stream")
async def leaderboard_stream():
    async def events():
        client = await redis_client()
        pubsub = client.pubsub()
        await pubsub.subscribe(REDIS_CHANNEL)
        last_snapshot = 0.0
        try:
            yield sse(await read_leaderboard(), event="snapshot")
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                now = time.monotonic()
                if message and message.get("type") == "message":
                    yield sse(await read_leaderboard(), event="update")
                    last_snapshot = now
                elif now - last_snapshot >= 5.0:
                    yield sse(await read_leaderboard(), event="snapshot")
                    last_snapshot = now
                await asyncio.sleep(0.05)
        finally:
            await pubsub.unsubscribe(REDIS_CHANNEL)
            await pubsub.aclose()
            await client.aclose()

    return StreamingResponse(events(), media_type="text/event-stream")