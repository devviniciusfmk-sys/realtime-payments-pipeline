import json
from pathlib import Path

import pytest

from payments.metadata import committed_files, upload_path


def write(log, batch, *entries):
    partition = "file:///spark/event_date=2026-01-01/"
    rows = [
        json.dumps({"path": partition + name, "action": action})
        for name, action in entries
    ]
    (log / batch).write_text("v1\n" + "\n".join(rows))


@pytest.mark.parametrize("snap_first", [False, True])
def test_snapshot_replaces_batch_and_replays_changes(tmp_path, snap_first):
    log = tmp_path / "_spark_metadata"
    log.mkdir()
    names = ["9", "9.compact"]
    for name in reversed(names) if snap_first else names:
        write(log, name, (name + ".parquet", "add"))
    write(log, "10", ("9.compact.parquet", "remove"), ("live.parquet", "add"))
    assert committed_files(tmp_path) == [Path("event_date=2026-01-01/live.parquet")]


def test_missing_log(tmp_path):
    with pytest.raises(FileNotFoundError, match="Missing Spark"):
        committed_files(tmp_path)


def test_rejects_invalid_filename(tmp_path):
    log = tmp_path / "_spark_metadata"
    log.mkdir()
    write(log, "0", ("file%27name.parquet", "add"))
    with pytest.raises(ValueError):
        committed_files(tmp_path)


def test_upload_checks_resolved_path(tmp_path):
    root = tmp_path / "landing"
    root.mkdir()
    (root / "outside").symlink_to(tmp_path)
    for path in ["outside/file.parquet", "unsafe'file.parquet"]:
        with pytest.raises(ValueError):
            upload_path(root, Path(path))
    assert upload_path(root, Path("ok.parquet")) == root / "ok.parquet"


def test_upload_checks_landing_directory_name(tmp_path):
    root = tmp_path / "owner's landing"
    root.mkdir()
    with pytest.raises(ValueError):
        upload_path(root, Path("file.parquet"))
