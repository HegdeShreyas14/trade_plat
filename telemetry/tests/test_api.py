"""Regression tests for the submission upload endpoint.

contestant_id is joined onto the upload directory, and whatever already sits at
the resulting path is rmtree'd before the new archive is extracted. An id like
"../x" or "/x" therefore used to delete a directory outside the upload area.

Run from the repo root:
    pip install -r telemetry/requirements.txt httpx pytest
    pytest telemetry/tests
"""
import io
import sys
import zipfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from telemetry import api  # noqa: E402


def zip_bytes():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("solution.py", "def on_market_update(snapshot, exchange):\n    pass\n")
    return buf.getvalue()


@pytest.fixture
def upload_root(tmp_path, monkeypatch):
    root = tmp_path / "uploads"
    root.mkdir()
    monkeypatch.setattr(api, "TMP_UPLOAD_DIR", str(root))

    # A valid upload kicks off the orchestrator in the background; stub the
    # subprocess so the test never launches it.
    class FakeProcess:
        async def wait(self):
            return 0

    async def fake_exec(*args, **kwargs):
        return FakeProcess()

    monkeypatch.setattr(api.asyncio, "create_subprocess_exec", fake_exec)
    return root


def upload(contestant_id):
    with TestClient(api.app) as client:
        return client.post(
            "/api/v1/submissions/upload",
            files={"file": ("bot.zip", zip_bytes(), "application/zip")},
            data={"contestant_id": contestant_id},
        )


@pytest.mark.parametrize(
    "contestant_id",
    ["../victim", "..", "nested/../../victim", "a/b", "-leading-dash", ".hidden",
     "has space", "x" * 65],
)
def test_rejects_ids_that_are_not_a_single_safe_name(upload_root, contestant_id):
    victim = upload_root.parent / "victim"
    victim.mkdir(exist_ok=True)
    (victim / "keep.txt").write_text("must survive")

    response = upload(contestant_id)

    assert response.status_code == 400
    assert (victim / "keep.txt").read_text() == "must survive"


def test_absolute_path_cannot_redirect_the_upload(upload_root, tmp_path):
    # os.path.join discards the base when the second part is absolute.
    victim = tmp_path / "abs-victim"
    victim.mkdir()
    (victim / "keep.txt").write_text("must survive")

    response = upload(str(victim))

    assert response.status_code == 400
    assert (victim / "keep.txt").read_text() == "must survive"


@pytest.mark.parametrize("contestant_id", ["alice", "team_42", "Bot-7", "x" * 64])
def test_accepts_plain_names_and_extracts_inside_the_upload_root(upload_root, contestant_id):
    response = upload(contestant_id)

    assert response.status_code == 200, response.text
    assert (upload_root / contestant_id / "solution.py").is_file()
