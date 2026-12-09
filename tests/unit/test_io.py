"""Tests for state storage, the landing writer and the uploader."""

import json
from datetime import datetime, timezone

import pytest

from extractor.remote_state import pull_state, push_state
from extractor.state import StateStore
from extractor.upload import upload_pending
from extractor.writer import LandingWriter


def test_state_round_trip_and_no_temp_files(tmp_path):
    path = tmp_path / "s" / "watermarks.json"
    s = StateStore(path)
    s.set("k", 1)
    s.save()
    assert StateStore(path).get("k") == 1
    assert [p.name for p in path.parent.iterdir()] == ["watermarks.json"]


def test_writer_envelope_and_partition_path(tmp_path):
    w = LandingWriter(tmp_path, "run1", now=datetime(2026, 12, 3, tzinfo=timezone.utc))
    path = w.write_page("top_artists", 1, {"items": []})

    assert path == tmp_path / "top_artists" / "ingest_date=2026-12-03" / "run1_0001.json"
    body = json.loads(path.read_text())
    assert body["payload"] == {"items": []}
    assert body["_meta"]["run_id"] == "run1" and body["_meta"]["entity"] == "top_artists"


class FakeFiles:
    def __init__(self, fail_on=None):
        self.uploaded, self.fail_on = [], fail_on

    def upload(self, target, fh, overwrite):
        if target.endswith(self.fail_on or "\0"):
            raise RuntimeError("network down")
        self.uploaded.append((target, fh.read(), overwrite))


class FakeWorkspace:
    def __init__(self, files):
        self.files = files


def test_upload_moves_files_to_archive(tmp_path):
    landing = tmp_path / "landing"
    (landing / "e" / "ingest_date=2026-12-03").mkdir(parents=True)
    (landing / "e" / "ingest_date=2026-12-03" / "a.json").write_text("{}")

    files = FakeFiles()
    n = upload_pending(landing, "/Volumes/c/s/v/", FakeWorkspace(files))

    assert n == 1
    assert files.uploaded[0][0] == "/Volumes/c/s/v/e/ingest_date=2026-12-03/a.json"
    assert not list(landing.rglob("*.json"))
    assert (tmp_path / "uploaded" / "e" / "ingest_date=2026-12-03" / "a.json").exists()


def test_upload_failure_leaves_remaining_files_pending(tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "1.json").write_text("{}")
    (landing / "2.json").write_text("{}")
    with pytest.raises(RuntimeError):
        upload_pending(landing, "/Volumes/v", FakeWorkspace(FakeFiles(fail_on="2.json")))
    assert [p.name for p in landing.glob("*.json")] == ["2.json"]


class FakeDownload:
    def __init__(self, data):
        import io

        self.contents = io.BytesIO(data)


class StateFiles(FakeFiles):
    def __init__(self, remote=None):
        super().__init__()
        self.remote = remote

    def download(self, path):
        from databricks.sdk.errors import NotFound

        if self.remote is None:
            raise NotFound("missing")
        return FakeDownload(self.remote)


def test_state_pull_writes_remote_file(tmp_path):
    local = tmp_path / "state" / "watermarks.json"
    assert pull_state("/Volumes/c/s/state/w.json", local, FakeWorkspace(StateFiles(b'{"k": 1}')))
    assert StateStore(local).get("k") == 1


def test_state_pull_first_run_leaves_no_file(tmp_path):
    local = tmp_path / "state" / "watermarks.json"
    assert not pull_state("/Volumes/c/s/state/w.json", local, FakeWorkspace(StateFiles()))
    assert not local.exists()


def test_state_push_overwrites_remote(tmp_path):
    local = tmp_path / "watermarks.json"
    local.write_text('{"k": 2}')
    files = StateFiles()
    push_state(local, "/Volumes/c/s/state/w.json", FakeWorkspace(files))
    assert files.uploaded == [("/Volumes/c/s/state/w.json", b'{"k": 2}', True)]
    