"""One owner-context capture refreshes usage without scanning or changing v3."""

import copy
import errno
import fcntl
import json
import os
import sqlite3
import stat
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_publish_inventory import prepared, publish

from pipelines import inventory, uid_inventory, usage
from pipelines.usage_capture import publish_captured_usage


RUN = "00000000-0000-4000-8000-000000000015"
REVISION = "686a958623b23e560d18ae6546df88ffc1f33acd"
SNAPSHOT = "2026-12-17T00:00:00Z"


@pytest.fixture
def captured(tmp_path):
    base = tmp_path.resolve()
    root = base / "alice"
    root.mkdir(mode=0o700)
    source = base / "personal.jsonl"
    uid = os.getuid()

    def row(path, **fields):
        return {
            "path": str(path), "name": path.name, "code": 0, "st_size": 7,
            "st_mode": stat.S_IFREG | 0o600, "st_uid": uid, "st_gid": os.getgid(),
            "st_nlink": 1, "st_ino": 2**64 - 1,
            "st_atime_ns": 1700000000000000001, "st_mtime_ns": 1700000000000000002,
            "st_ctime_ns": 1700000000000000003, **fields,
        }

    rows = [row(root, st_mode=stat.S_IFDIR | 0o700), row(root / "owned"),
            row(root / "collaborator", st_uid=uid + 1)]
    source.write_bytes(b"".join(inventory._encode(value) for value in rows))
    source.chmod(0o600)
    info = root.stat()
    capture = {
        "root": str(root), "status": "complete", "snapshot_at": SNAPSHOT,
        "scan_run_id": RUN, "job_id": 310, "execution_uid": uid,
        "root_identity": {"device": info.st_dev, "inode": info.st_ino},
        "inventory": uid_inventory._checksum(source),
    }
    return SimpleNamespace(
        root=root, source=source, rows=rows, capture=capture,
        output=root / ".gbi" / "usage.sqlite3",
    )


def refresh(value, **kwargs):
    return publish_captured_usage(
        value.capture, nightly_run_id=RUN, revision=REVISION, **kwargs,
    )


def rewrite(value):
    value.source.write_bytes(b"".join(inventory._encode(row) for row in value.rows))
    value.capture["inventory"] = uid_inventory._checksum(value.source)


def metadata(value):
    with closing(sqlite3.connect(value.output)) as db:
        return dict(db.execute("SELECT key, value FROM metadata"))


def test_mixed_visible_uids_share_the_existing_directory_totals(captured):
    source_bytes = captured.source.read_bytes()
    source_identity = uid_inventory._identity(captured.source.stat())
    descriptor = copy.deepcopy(captured.capture)
    result = refresh(captured)
    assert result == captured.root / ".gbi" / "inventory" / "usage-latest.json"
    assert not result.with_name("latest.json").exists()
    completion = json.loads(result.read_bytes())
    assert completion["inventory"] == str(captured.source)
    assert completion["snapshot_at"] == SNAPSHOT
    assert completion["revision"] == REVISION
    assert (completion["report_entries"], completion["report_apparent_bytes"]) == ("3", "21")
    with closing(sqlite3.connect(captured.output)) as db:
        assert db.execute("SELECT apparent_bytes, entries FROM directories WHERE path='.'").fetchone() == (21, 3)
        assert db.execute("SELECT path FROM lifecycle_files").fetchall() == [(str(captured.root / "owned"),)]
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    assert metadata(captured)["snapshot_at"] == "2026-12-17T00:00:00+00:00"
    assert metadata(captured)["source"] == str(captured.source)
    assert captured.source.read_bytes() == source_bytes
    assert uid_inventory._identity(captured.source.stat()) == source_identity
    assert captured.capture == descriptor
    assert not list(captured.root.rglob("*.jsonl"))


@pytest.mark.parametrize("code", [errno.EACCES, errno.EPERM], ids=["eacces", "eperm"])
def test_foreign_owned_denied_directory_keeps_partial_coverage(captured, code):
    captured.rows.append(dict(captured.rows[2], path=str(captured.root / "denied"),
                              st_mode=stat.S_IFDIR | 0o700, code=code))
    captured.capture["status"] = "partial"
    rewrite(captured)
    source_bytes = captured.source.read_bytes()
    descriptor = copy.deepcopy(captured.capture)
    completion = json.loads(refresh(captured).read_bytes())
    assert completion["report_status"] == "partial"
    assert completion["report_unreadable_directories"] == "1"
    assert (completion["report_entries"], completion["report_apparent_bytes"]) == ("4", "28")
    assert metadata(captured)["complete_input"] == "false"
    with closing(sqlite3.connect(captured.output)) as db:
        assert db.execute("SELECT path FROM lifecycle_files").fetchall() == [
            (str(captured.root / "owned"),),
        ]
    assert captured.source.read_bytes() == source_bytes
    assert json.loads(source_bytes.splitlines()[-1])["code"] == code
    assert captured.capture == descriptor


@pytest.mark.parametrize("invalid", [
    "regular", "root", "coverage", "outside", "eio", "negative-size",
    "malformed-stat",
])
def test_invalid_denied_capture_keeps_the_previous_report(captured, invalid):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    denied = captured.rows[0 if invalid == "root" else -1]
    denied.update(st_mode=stat.S_IFDIR | 0o700, code=errno.EPERM)
    captured.capture["status"] = "partial"
    if invalid == "regular":
        denied["st_mode"] = stat.S_IFREG | 0o600
    elif invalid == "coverage":
        captured.capture["status"] = "complete"
    elif invalid == "outside":
        denied["path"] = str(captured.root.parent / "another-owner" / "denied")
    elif invalid == "eio":
        denied["code"] = errno.EIO
    elif invalid == "negative-size":
        denied["st_size"] = -1
    elif invalid == "malformed-stat":
        denied["st_ino"] = "not-an-inode"
    rewrite(captured)
    with pytest.raises(ValueError, match="publication failed"):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


@pytest.mark.parametrize("field", [
    "st_size", "st_mode", "st_uid", "st_gid", "st_nlink", "st_ino",
    "st_atime_ns", "st_mtime_ns", "st_ctime_ns",
])
def test_denied_directory_requires_every_stat_field(captured, field):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    denied = captured.rows[-1]
    denied.update(st_mode=stat.S_IFDIR | 0o700, code=errno.EPERM)
    del denied[field]
    captured.capture["status"] = "partial"
    rewrite(captured)
    with pytest.raises(ValueError, match="publication failed"):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


@pytest.mark.parametrize("personal,strict_root,per_root", [
    (True, False, False), (True, False, True),
    (False, False, True), (False, True, True),
])
def test_denied_directory_is_not_accepted_outside_strict_personal_capture(
            captured, tmp_path, personal, strict_root, per_root,
        ):
    captured.rows[-1].update(st_mode=stat.S_IFDIR | 0o700, code=errno.EPERM)
    rewrite(captured)
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(usage.SCHEMA)
        with pytest.raises(ValueError):
            usage.aggregate(
                db, [captured.source], str(captured.root), str(tmp_path), usage.EPOCH,
                personal=personal, strict_root=strict_root, per_root=per_root,
            )


@pytest.mark.parametrize("invalid", ["error", "size", "outside", "missing-root", "duplicate-root", "coverage"])
def test_invalid_captured_rows_keep_the_previous_report(captured, invalid):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    if invalid == "error":
        captured.rows[-1]["code"] = errno.EIO
    elif invalid == "size":
        captured.rows[-1]["st_size"] = -1
    elif invalid == "outside":
        captured.rows[-1]["path"] = str(captured.root.parent / "another-owner" / "file")
    elif invalid == "missing-root":
        captured.rows.pop(0)
    elif invalid == "duplicate-root":
        captured.rows.append(captured.rows[0])
    else:
        captured.capture["status"] = "partial"
    rewrite(captured)
    with pytest.raises(ValueError, match="publication failed"):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


@pytest.mark.parametrize("field,value", [
    ("execution_uid", -1), ("execution_uid", os.getuid() + 1),
    ("snapshot_at", "2999-01-01T00:00:00Z"), ("snapshot_at", "2026-12-17"),
    ("scan_run_id", "invalid"), ("job_id", 0),
    ("root_identity", {"device": 0, "inode": 1}),
    ("inventory", {"path": "/invalid", "bytes": 0, "sha256": "invalid"}),
])
def test_invalid_descriptor_keeps_the_previous_report(captured, field, value):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    captured.capture[field] = value
    with pytest.raises((ValueError, OSError)):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


def test_changed_and_stale_captures_keep_the_previous_report(captured):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    captured.source.write_bytes(captured.source.read_bytes().replace(b'"st_size":7', b'"st_size":8', 1))
    with pytest.raises(ValueError, match="verified history"):
        refresh(captured)
    captured.capture["inventory"] = uid_inventory._checksum(captured.source)
    captured.capture["snapshot_at"] = "2026-12-16T00:00:00Z"
    with pytest.raises(ValueError, match="older"):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


def test_source_change_with_restored_mtime_is_rejected_before_replace(captured, monkeypatch):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    aggregate = usage.aggregate

    def change_after_read(*args, **kwargs):
        counts = aggregate(*args, **kwargs)
        before = captured.source.stat()
        captured.source.write_bytes(captured.source.read_bytes().replace(b'"st_size":7', b'"st_size":8', 1))
        os.utime(captured.source, ns=(before.st_atime_ns, before.st_mtime_ns))
        return counts

    monkeypatch.setattr(usage, "aggregate", change_after_read)
    with pytest.raises(ValueError, match="publication failed"):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


def test_fss_success_failure_and_absence_keep_existing_semantics(captured):
    fss = captured.source.with_name("fss.json")
    fss.write_text(json.dumps({"owner_uid": os.getuid(), "used_bytes": 123,
                               "observed_at": SNAPSHOT, "source": "synthetic OCI FSS usage"}))
    refresh(captured, fss_usage=str(fss))
    before = metadata(captured)
    refresh(captured, fss_carry_forward=True)
    carried = metadata(captured)
    assert carried["fss_used_bytes"] == before["fss_used_bytes"] == "123"
    assert carried["fss_observed_at"] == before["fss_observed_at"]
    assert "fss_lookup_failed_at" in carried
    refresh(captured)
    assert not any(key.startswith("fss_") for key in metadata(captured))


def test_fss_mismatch_or_conflicting_options_keep_the_previous_report(captured):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    fss = captured.source.with_name("fss.json")
    fss.write_text(json.dumps({"owner_uid": os.getuid() + 1, "used_bytes": 123, "observed_at": SNAPSHOT}))
    for kwargs in ({"fss_usage": str(fss)}, {"fss_usage": str(fss), "fss_carry_forward": True}):
        with pytest.raises(ValueError, match="publication failed"):
            refresh(captured, **kwargs)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


def test_v3_pointer_and_pair_survive_usage_refresh_and_retry(captured, tmp_path):
    value = prepared(tmp_path.resolve(), root=captured.root)
    latest = publish(value)
    current = json.loads(latest.read_bytes())
    paths = [latest, *(Path(current[key]) for key in ("inventory", "parquet"))]
    before = {path: path.read_bytes() for path in paths}
    first = refresh(captured)
    assert refresh(captured) == first
    assert all(path.read_bytes() == raw for path, raw in before.items())
    assert json.loads(first.read_bytes())["report_entries"] == "3"


def test_invalid_v3_pointer_keeps_the_previous_report(captured, tmp_path):
    latest = publish(prepared(tmp_path.resolve(), root=captured.root))
    result = refresh(captured)
    current = json.loads(latest.read_bytes())
    current["inventory_manifest_sha256"] = "invalid"
    latest.write_bytes(inventory._encode(current))
    previous = captured.output.read_bytes(), result.read_bytes(), latest.read_bytes()
    with pytest.raises(ValueError, match="manifest commitment differs"):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes(), latest.read_bytes()) == previous


def test_non_jsonl_capture_keeps_the_previous_report(captured):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    captured.source = captured.source.rename(captured.source.with_suffix(".parquet"))
    captured.capture["inventory"] = uid_inventory._checksum(captured.source)
    with pytest.raises(ValueError, match="completed JSONL"):
        refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous


def test_lock_contention_preserves_existing_publication(captured):
    result = refresh(captured)
    previous = captured.output.read_bytes(), result.read_bytes()
    with result.with_name(".collection.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            refresh(captured)
    assert (captured.output.read_bytes(), result.read_bytes()) == previous
