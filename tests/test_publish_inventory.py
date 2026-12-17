"""Owner-local publication commits one verified pair without retiring data."""

import base64
import fcntl
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from pipelines import inventory
from pipelines import publish_inventory as publication


def description(path, key):
    raw = path.read_bytes()
    return {"key": key, "bytes": len(raw),
            "sha256": base64.b64encode(hashlib.sha256(raw).digest()).decode(),
            "etag": "synthetic-etag"}


def save_receipt(value):
    projected = {key: value.receipt[key] for key in publication.MANIFEST_FIELDS}
    value.receipt["inventory_manifest_sha256"] = hashlib.sha256(
        inventory._encode(projected)[:-1]
    ).hexdigest()
    raw = inventory._encode(value.receipt)[:-1]
    value.receipt_path.write_bytes(raw)
    value.receipt_path.chmod(0o600)
    value.reference = {
        "key": f"inventory/{value.receipt['uid']}/{value.receipt['nightly_run_id']}/receipt.json",
        "bytes": len(raw), "sha256": publication._sha256(raw),
    }
    return value


def prepared(tmp_path, *, root=None, second=0, foreign=False):
    root = root or tmp_path / "lustre" / "users" / "alice"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    inputs = tmp_path / f"inputs-{uuid4()}"
    inputs.mkdir(mode=0o700)
    uid, run = os.getuid(), str(uuid4())
    snapshot = f"2026-12-17T00:00:{second:02}Z"
    row = {
        "name": "synthetic.dat", "path": str(root / "synthetic.dat"),
        "code": 0, "st_size": 7, "source_root": str(root),
        "st_uid": uid + int(foreign), "st_gid": os.getgid(), "st_mode": 0o100600,
        "st_nlink": 1, "st_ino": 2**64 - 1,
        "st_atime": 1700000000.0, "st_mtime": 1700000000.0, "st_ctime": 1700000000.0,
        "st_atime_ns": 1700000000000000001, "st_mtime_ns": 1700000000000000002,
        "st_ctime_ns": 1700000000000000003,
    }
    raw = inputs / "raw.jsonl"
    raw.write_bytes(inventory._encode(row) * 2)
    jsonl, parquet = inputs / "inventory.jsonl", inputs / "inventory.parquet"
    inventory.write_pair(raw, jsonl, parquet)
    prefix = f"inventory/{uid}/{run}"
    receipt = {
        "schema_version": 3, "inventory_schema_version": 3,
        "owner": "alice", "uid": uid, "nightly_run_id": run, "job_id": 310,
        "execution_uid": 10001, "root": str(root), "snapshot_at": snapshot,
        "status": "complete", "coverage_status": "complete", "entries": 2,
        "roots": [{"root": str(root), "status": "complete", "snapshot_at": snapshot,
                   "scan_run_id": str(uuid4()), "job_id": 309, "execution_uid": 10001}],
        "inventory": description(jsonl, f"{prefix}/inventory.jsonl"),
        "parquet": description(parquet, f"{prefix}/inventory.parquet"),
    }
    return save_receipt(SimpleNamespace(
        root=root, receipt=receipt, receipt_path=inputs / "receipt.json",
        jsonl=jsonl, parquet=parquet,
    ))


def publish(value, previous=None):
    return publication.publish_latest(
        value.root, value.receipt_path, value.reference, value.jsonl, value.parquet,
        previous_sha256=previous,
    )


def pointer_sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_pair_and_manifest_match_the_current_login_reader_contract(tmp_path):
    value = prepared(tmp_path)
    latest = publish(value)
    manifest = json.loads(latest.read_bytes())
    directory = value.root / ".gbi" / "inventory"
    assert latest == directory / "latest.json"
    assert manifest["uid"] == os.getuid() and manifest["root"] == str(value.root)
    assert manifest["schema_version"] == manifest["inventory_schema_version"] == 3
    assert manifest["entries"] == 2 and manifest["receipt"] == value.reference
    jsonl, parquet = Path(manifest["inventory"]), Path(manifest["parquet"])
    assert jsonl.parent == parquet.parent == directory
    assert jsonl.stem == parquet.stem
    assert (jsonl.suffix, parquet.suffix) == (".jsonl", ".parquet")
    assert jsonl.read_bytes() == value.jsonl.read_bytes()
    assert parquet.read_bytes() == value.parquet.read_bytes()
    for path in (jsonl, parquet, latest):
        assert path.stat().st_uid == os.getuid()
        assert path.stat().st_mode & 0o777 == 0o600
    assert directory.stat().st_mode & 0o777 == 0o700
    assert not list(directory.glob(".publish-*"))


def test_switch_occurs_only_after_complete_pair_and_keeps_old_data(tmp_path, monkeypatch):
    first = prepared(tmp_path)
    latest = publish(first)
    before = latest.read_bytes()
    old = json.loads(before)
    usage = first.root / ".gbi" / "usage.sqlite3"
    usage.write_bytes(b"unchanged ordinary usage")
    research = first.root / "research.dat"
    research.write_bytes(b"unchanged researcher data")
    second = prepared(tmp_path, root=first.root, second=1)
    write_manifest = publication.run_usage.write_manifest

    def observe_switch(path, value):
        assert path.read_bytes() == before
        assert Path(value["inventory"]).read_bytes() == second.jsonl.read_bytes()
        assert Path(value["parquet"]).read_bytes() == second.parquet.read_bytes()
        return write_manifest(path, value)

    monkeypatch.setattr(publication.run_usage, "write_manifest", observe_switch)
    publish(second, hashlib.sha256(before).hexdigest())
    assert json.loads(latest.read_bytes())["nightly_run_id"] == second.receipt["nightly_run_id"]
    assert Path(old["inventory"]).read_bytes() == first.jsonl.read_bytes()
    assert Path(old["parquet"]).read_bytes() == first.parquet.read_bytes()
    assert usage.read_bytes() == b"unchanged ordinary usage"
    assert research.read_bytes() == b"unchanged researcher data"


@pytest.mark.parametrize("change", ["reference", "key", "commitment", "uid", "root", "rows", "parquet"])
def test_invalid_history_never_replaces_the_current_pair(tmp_path, change):
    first = prepared(tmp_path)
    latest = publish(first)
    before = latest.read_bytes()
    second = prepared(tmp_path, root=first.root, second=1)
    if change == "reference":
        second.reference["sha256"] = publication._sha256(b"unrelated")
    elif change == "key":
        second.reference["key"] = second.reference["key"].replace("receipt.json", "other.json")
    elif change == "commitment":
        second.receipt["inventory_manifest_sha256"] = "b" * 64
        raw = inventory._encode(second.receipt)[:-1]
        second.receipt_path.write_bytes(raw)
        second.reference.update(bytes=len(raw), sha256=publication._sha256(raw))
    elif change in ("uid", "rows", "root"):
        if change == "uid":
            second.receipt["uid"] += 1
        elif change == "rows":
            second.receipt["entries"] += 1
        else:
            second.receipt["root"] += "/other"
        save_receipt(second)
    else:
        raw = second.parquet.read_bytes()
        second.parquet.write_bytes(b"X" + raw[1:])
    with pytest.raises(ValueError):
        publish(second, hashlib.sha256(before).hexdigest())
    assert latest.read_bytes() == before
    assert len(list(latest.parent.glob("lustre-*"))) == 2
    assert not list(latest.parent.glob(".publish-*"))


def test_matching_hashes_do_not_allow_foreign_uid_rows(tmp_path):
    value = prepared(tmp_path, foreign=True)
    with pytest.raises(ValueError, match="another UID"):
        publish(value)
    assert not (value.root / ".gbi" / "inventory" / "latest.json").exists()


def test_partial_other_roots_and_owned_error_rows_are_preserved(tmp_path):
    value = prepared(tmp_path)
    project = str(tmp_path / "lustre" / "projects" / "synthetic")
    shared = str(tmp_path / "lustre" / "shared" / "unavailable")
    rows = [inventory._read(line) for line in value.jsonl.read_bytes().splitlines()]
    rows[1].update(path=project + "/error.dat", source_root=project,
                   code=13, st_ctime_ns=None, last_used=None)
    raw = value.jsonl.with_name("mixed-raw.jsonl")
    raw.write_bytes(b"".join(inventory._encode(row) for row in rows))
    value.jsonl = value.jsonl.with_name("mixed.jsonl")
    value.parquet = value.parquet.with_name("mixed.parquet")
    inventory.write_pair(raw, value.jsonl, value.parquet)
    value.receipt["inventory"] = description(value.jsonl, value.receipt["inventory"]["key"])
    value.receipt["parquet"] = description(value.parquet, value.receipt["parquet"]["key"])
    value.receipt["coverage_status"] = "partial"
    value.receipt["roots"] = sorted([
        *value.receipt["roots"],
        {**value.receipt["roots"][0], "root": project, "status": "partial"},
        {"root": shared, "status": "unavailable", "snapshot_at": None,
         "scan_run_id": None, "job_id": None, "execution_uid": None},
    ], key=lambda item: item["root"])
    save_receipt(value)
    manifest = json.loads(publish(value).read_bytes())
    assert manifest["coverage_status"] == "partial"
    assert manifest["roots"] == value.receipt["roots"]
    assert Path(manifest["inventory"]).read_bytes() == value.jsonl.read_bytes()
    assert Path(manifest["parquet"]).read_bytes() == value.parquet.read_bytes()


@pytest.mark.parametrize("change", ["symlink", "hardlink", "shared"])
def test_sources_must_be_private_single_link_files(tmp_path, change):
    value = prepared(tmp_path)
    if change == "symlink":
        alias = value.jsonl.parent / "alias.jsonl"
        alias.symlink_to(value.jsonl)
        value.jsonl = alias
    elif change == "hardlink":
        os.link(value.jsonl, value.jsonl.parent / "alias.jsonl")
    else:
        value.jsonl.chmod(0o644)
    with pytest.raises(ValueError, match="canonical, caller-owned and private"):
        publish(value)


@pytest.mark.parametrize("broken", [False, True])
def test_existing_pointer_symlink_is_never_replaced(tmp_path, broken):
    value = prepared(tmp_path)
    directory = value.root / ".gbi" / "inventory"
    directory.mkdir(mode=0o700, parents=True)
    target = tmp_path / "other.json"
    if not broken:
        target.write_bytes(b"unrelated")
    latest = directory / "latest.json"
    latest.symlink_to(target)
    with pytest.raises((ValueError, FileNotFoundError)):
        publish(value)
    assert latest.is_symlink()
    assert not list(directory.glob("lustre-*"))


def test_retry_verifies_existing_pair_once_without_reading_source_pair(tmp_path, monkeypatch):
    value = prepared(tmp_path)
    latest = publish(value)
    before = latest.read_bytes()
    value.jsonl.unlink()
    value.parquet.unlink()
    original, read_paths = publication._file, []

    @publication.contextmanager
    def tracked(path):
        read_paths.append(path)
        with original(path) as source:
            yield source

    monkeypatch.setattr(publication, "_file", tracked)
    assert publish(value) == latest
    assert latest.read_bytes() == before
    manifest = json.loads(before)
    assert read_paths.count(Path(manifest["inventory"])) == 1
    assert read_paths.count(Path(manifest["parquet"])) == 1


@pytest.mark.parametrize("when", ["first_file", "pointer"])
def test_interrupted_switch_is_safe_and_exact_retry_resumes(tmp_path, monkeypatch, when):
    first = prepared(tmp_path)
    latest = publish(first)
    before = latest.read_bytes()
    second = prepared(tmp_path, root=first.root, second=1)
    rename, write = publication.os.rename, publication.run_usage.write_manifest

    def interrupt_file(source, target):
        rename(source, target)
        raise KeyboardInterrupt("synthetic interruption after first completed file")

    def interrupt_pointer(path, manifest):
        write(path, manifest)
        raise KeyboardInterrupt("synthetic interruption after pointer switch")

    monkeypatch.setattr(publication.os, "rename", interrupt_file if when == "first_file" else rename)
    monkeypatch.setattr(publication.run_usage, "write_manifest", interrupt_pointer if when == "pointer" else write)
    with pytest.raises(KeyboardInterrupt):
        publish(second, hashlib.sha256(before).hexdigest())
    current = json.loads(latest.read_bytes())
    assert all(Path(current[kind]).is_file() for kind in ("inventory", "parquet"))
    assert (latest.read_bytes() == before) == (when == "first_file")
    monkeypatch.setattr(publication.os, "rename", rename)
    monkeypatch.setattr(publication.run_usage, "write_manifest", write)
    publish(second, hashlib.sha256(before).hexdigest())
    assert json.loads(latest.read_bytes())["nightly_run_id"] == second.receipt["nightly_run_id"]


def test_concurrent_collector_and_stale_pointer_are_refused(tmp_path):
    first = prepared(tmp_path)
    latest = publish(first)
    before = latest.read_bytes()
    second = prepared(tmp_path, root=first.root, second=1)
    with (latest.parent / ".collection.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            publish(second, hashlib.sha256(before).hexdigest())
    with pytest.raises(ValueError, match="changed since"):
        publish(second)
    assert latest.read_bytes() == before
    assert len(list(latest.parent.glob("lustre-*"))) == 2


def test_process_exit_before_pointer_keeps_a_complete_readable_current_pair(tmp_path):
    first = prepared(tmp_path)
    latest = publish(first)
    before = latest.read_bytes()
    second = prepared(tmp_path, root=first.root, second=1)
    reference = second.receipt_path.with_name("reference.json")
    reference.write_bytes(inventory._encode(second.reference))
    reference.chmod(0o600)
    worker = """
import os
from pipelines import publish_inventory as publication
rename = publication.os.rename
def interrupted(source, target):
    rename(source, target)
    os._exit(73)
publication.os.rename = interrupted
publication.main()
"""
    result = subprocess.run([
        sys.executable, "-c", worker, "--root", str(second.root),
        "--receipt", str(second.receipt_path), "--receipt-reference", str(reference),
        "--inventory", str(second.jsonl), "--parquet", str(second.parquet),
        "--previous-sha256", hashlib.sha256(before).hexdigest(),
    ], cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, check=False)
    assert result.returncode == 73, result.stderr
    assert latest.read_bytes() == before
    # Abrupt exit skips Python's temporary-directory cleanup. Retirement is a
    # separate integration; the publisher never guesses which old files to delete.
    abandoned = set(latest.parent.glob(".publish-*"))
    assert len(abandoned) == 1
    publish(second, hashlib.sha256(before).hexdigest())
    current = json.loads(latest.read_bytes())
    assert Path(current["inventory"]).read_bytes() == second.jsonl.read_bytes()
    assert Path(current["parquet"]).read_bytes() == second.parquet.read_bytes()
    assert set(latest.parent.glob(".publish-*")) == abandoned


def test_legacy_pointer_and_older_snapshot_remain_unchanged(tmp_path):
    value = prepared(tmp_path, second=1)
    latest = publish(value)
    before = latest.read_bytes()
    older = prepared(tmp_path, root=value.root)
    with pytest.raises(ValueError, match="roll back"):
        publish(older, pointer_sha(latest))
    assert latest.read_bytes() == before
    latest.write_bytes(b'{"schema_version":2,"inventory":"legacy.jsonl"}\n')
    legacy = latest.read_bytes()
    with pytest.raises(ValueError, match="legacy or foreign"):
        publish(older, pointer_sha(latest))
    assert latest.read_bytes() == legacy


def test_maintained_entrypoint_uses_the_same_publication_path(tmp_path):
    value = prepared(tmp_path)
    reference = value.receipt_path.with_name("receipt-reference.json")
    reference.write_bytes(inventory._encode(value.reference))
    reference.chmod(0o600)
    result = subprocess.run([
        sys.executable, "-m", "pipelines.publish_inventory",
        "--root", str(value.root), "--receipt", str(value.receipt_path),
        "--receipt-reference", str(reference), "--inventory", str(value.jsonl),
        "--parquet", str(value.parquet),
    ], cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    assert (value.root / ".gbi" / "inventory" / "latest.json").is_file()
