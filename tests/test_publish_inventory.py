"""Owner-local publication and opt-in verified prior-pair retirement."""

import base64
import fcntl
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import timedelta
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


def prior_pair(tmp_path):
    first = prepared(tmp_path)
    latest = publish(first)
    old = {key: Path(value) for key, value in json.loads(latest.read_bytes()).items()
           if key in {"inventory", "parquet"}}
    second = prepared(tmp_path, root=first.root, second=1)
    publish(second, pointer_sha(latest))
    return first, second, latest, old


def retire(value, latest, **kwargs):
    observed = kwargs["current_sha256"] if "current_sha256" in kwargs else pointer_sha(latest)
    return publication.retire_verified(
        value.root, value.receipt_path, value.reference,
        current_sha256=observed,
    )


def test_explicit_retirement_removes_only_the_verified_prior_pair_and_retries(tmp_path):
    first, _, latest, old = prior_pair(tmp_path)
    current = json.loads(latest.read_bytes())
    kept = [latest, *(Path(current[key]) for key in ("inventory", "parquet"))]
    for path in (latest.parent / "lustre-unknown.jsonl", latest.parent / "active-plan.json",
                 first.root / ".gbi" / "usage.sqlite3", first.root / "research.dat"):
        path.write_bytes(b"unrelated and retained")
        kept.append(path)
    before = {path: path.read_bytes() for path in kept}
    assert all(path.is_file() for path in old.values())
    expected = [str(old[key]) for key in ("inventory", "parquet")]
    assert retire(first, latest) == {"removed": expected, "absent": []}
    assert all(not path.exists() for path in old.values())
    assert retire(first, latest) == {"removed": [], "absent": expected}
    assert all(path.read_bytes() == body for path, body in before.items())


def test_partial_retirement_syncs_and_retry_verifies_the_surviving_file(tmp_path, monkeypatch):
    first, _, latest, old = prior_pair(tmp_path)
    before = latest.read_bytes()
    unlink, sync = Path.unlink, publication._sync_directory
    synced = []

    def interrupted(path, *args, **kwargs):
        if path == old["parquet"]:
            raise OSError("synthetic second unlink failure")
        return unlink(path, *args, **kwargs)

    def tracked(path):
        synced.append(path)
        return sync(path)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", interrupted)
        patch.setattr(publication, "_sync_directory", tracked)
        with pytest.raises(OSError, match="synthetic second unlink"):
            retire(first, latest)
    assert synced == [latest.parent]
    assert not old["inventory"].exists() and old["parquet"].exists()
    assert latest.read_bytes() == before
    assert retire(first, latest) == {
        "removed": [str(old["parquet"])], "absent": [str(old["inventory"])],
    }


def test_process_exit_during_retirement_releases_lock_and_retry_finishes(tmp_path):
    first, _, latest, old = prior_pair(tmp_path)
    before = latest.read_bytes()
    worker = """
import json
import os
import sys
from pathlib import Path
from pipelines import publish_inventory as publication
unlink = Path.unlink
def interrupted(path, *args, **kwargs):
    unlink(path, *args, **kwargs)
    os._exit(73)
Path.unlink = interrupted
publication.retire_verified(
    sys.argv[1], sys.argv[2], json.loads(sys.argv[3]), current_sha256=sys.argv[4]
)
"""
    result = subprocess.run([
        sys.executable, "-c", worker, str(first.root), str(first.receipt_path),
        json.dumps(first.reference), pointer_sha(latest),
    ], cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, check=False)
    assert result.returncode == 73, result.stderr
    assert not old["inventory"].exists() and old["parquet"].exists()
    assert latest.read_bytes() == before
    assert retire(first, latest) == {
        "removed": [str(old["parquet"])], "absent": [str(old["inventory"])],
    }


def test_retry_after_completed_unlinks_repeats_directory_sync(tmp_path, monkeypatch):
    first, _, latest, old = prior_pair(tmp_path)
    sync = publication._sync_directory

    def interrupted(_path):
        raise OSError("synthetic sync failure after both unlinks")

    with monkeypatch.context() as patch:
        patch.setattr(publication, "_sync_directory", interrupted)
        with pytest.raises(OSError, match="synthetic sync failure"):
            retire(first, latest)
    assert all(not path.exists() for path in old.values())
    synced = []

    def tracked(path):
        synced.append(path)
        return sync(path)

    monkeypatch.setattr(publication, "_sync_directory", tracked)
    assert retire(first, latest) == {
        "removed": [], "absent": [str(old[key]) for key in ("inventory", "parquet")],
    }
    assert synced == [latest.parent]


@pytest.mark.parametrize("change", ["bytes", "symlink", "broken_symlink", "hardlink", "shared"])
def test_retirement_verifies_both_files_before_removing_either(tmp_path, change):
    first, _, latest, old = prior_pair(tmp_path)
    path = old["parquet"]
    if change == "bytes":
        body = path.read_bytes()
        path.write_bytes(b"X" + body[1:])
    elif change in {"symlink", "broken_symlink"}:
        path.unlink()
        path.symlink_to(first.parquet if change == "symlink" else tmp_path / "missing")
    elif change == "hardlink":
        os.link(path, tmp_path / "alias")
    else:
        path.chmod(0o644)
    before = latest.read_bytes()
    with pytest.raises((ValueError, FileNotFoundError)):
        retire(first, latest)
    assert old["inventory"].read_bytes() == first.jsonl.read_bytes()
    assert latest.read_bytes() == before
    assert path.exists() or path.is_symlink()


@pytest.mark.parametrize("change", ["reference", "key", "commitment", "uid", "root"])
def test_retirement_refuses_unverified_or_foreign_history(tmp_path, change):
    first, _, latest, old = prior_pair(tmp_path)
    if change == "reference":
        first.reference["sha256"] = publication._sha256(b"unrelated")
    elif change == "key":
        first.reference["key"] = first.reference["key"].replace("receipt.json", "other.json")
    elif change == "commitment":
        first.receipt["inventory_manifest_sha256"] = "b" * 64
        body = inventory._encode(first.receipt)[:-1]
        first.receipt_path.write_bytes(body)
        first.reference.update(bytes=len(body), sha256=publication._sha256(body))
    else:
        if change == "uid":
            first.receipt["uid"] += 1
        else:
            first.receipt["root"] += "/other"
        save_receipt(first)
    with pytest.raises(ValueError):
        retire(first, latest)
    assert all(path.exists() for path in old.values())


@pytest.mark.parametrize("change", ["current", "same_time", "newer"])
def test_retirement_refuses_current_or_not_strictly_older_snapshots(tmp_path, change):
    first, second, latest, old = prior_pair(tmp_path)
    if change == "current":
        first = second
    else:
        first.receipt["snapshot_at"] = f"2026-12-17T00:00:0{1 if change == 'same_time' else 2}Z"
        save_receipt(first)
    with pytest.raises(ValueError, match="strictly older non-current"):
        retire(first, latest)
    assert all(path.exists() for path in old.values())


@pytest.mark.parametrize("change", ["missing", "legacy", "commitment", "receipt", "pair", "outside"])
def test_retirement_requires_a_valid_current_v3_pointer_and_pair(tmp_path, change):
    first, _, latest, old = prior_pair(tmp_path)
    value = json.loads(latest.read_bytes())
    if change == "missing":
        observed = pointer_sha(latest)
        latest.unlink()
    else:
        if change == "legacy":
            value = {"inventory": "legacy.jsonl"}
        elif change == "commitment":
            value["inventory_manifest_sha256"] = "b" * 64
        elif change == "receipt":
            del value["receipt"]
        elif change == "pair":
            Path(value["parquet"]).unlink()
        else:
            value["parquet"] = str(old["parquet"])
        publication.run_usage.write_manifest(latest, value)
        observed = pointer_sha(latest)
    with pytest.raises((ValueError, FileNotFoundError)):
        retire(first, latest, current_sha256=observed)
    assert all(path.exists() for path in old.values())


@pytest.mark.parametrize("observed", [None, "wrong", "A" * 64, "0" * 64])
def test_retirement_refuses_missing_invalid_or_stale_observation(tmp_path, observed):
    first, _, latest, old = prior_pair(tmp_path)
    with pytest.raises(ValueError):
        retire(first, latest, current_sha256=observed)
    assert all(path.exists() for path in old.values())


@pytest.mark.parametrize("mode", [fcntl.LOCK_EX, fcntl.LOCK_SH])
def test_retirement_honours_existing_writer_and_reader_locks(tmp_path, mode):
    first, _, latest, old = prior_pair(tmp_path)
    with (latest.parent / ".collection.lock").open("a+") as lock:
        fcntl.flock(lock, mode | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            retire(first, latest)
    assert all(path.exists() for path in old.values())


@pytest.mark.parametrize("change", ["pointer", "prior_inode", "current_inode"])
def test_retirement_rechecks_pointer_and_all_file_identities_before_unlink(tmp_path, monkeypatch, change):
    first, _, latest, old = prior_pair(tmp_path)
    current = json.loads(latest.read_bytes())
    verify = publication._verify

    def changed(path, *args, **kwargs):
        result = verify(path, *args, **kwargs)
        if path == old["parquet"]:
            if change == "pointer":
                publication.run_usage.write_manifest(latest, {**current, "changed": True})
            else:
                target = old["inventory"] if change == "prior_inode" else Path(current["inventory"])
                replacement = latest.parent / "replacement"
                replacement.write_bytes(target.read_bytes())
                replacement.chmod(0o600)
                replacement.replace(target)
        return result

    monkeypatch.setattr(publication, "_verify", changed)
    with pytest.raises(ValueError, match="changed"):
        retire(first, latest)
    assert all(path.exists() for path in old.values())


def legacy_pointer(value, monkeypatch, *, partial=False, parquet=False):
    """Use the actual runner and SQLite publisher; only the stat stream is fake."""
    row = inventory._read(value.jsonl.read_bytes().splitlines()[0])
    rows = [{**row, "path": str(value.root), "name": value.root.name,
             "st_mode": 0o40700, "st_size": 0}, row]
    if partial:
        rows.append({**row, "path": str(value.root / "unreadable"), "name": "unreadable",
                     "st_mode": 0o40700, "code": 13})
    original = subprocess.run

    def command(argv, **kwargs):
        if Path(argv[0]).name == "synthetic-stat":
            output = next(arg.removeprefix("--outfile=") for arg in argv if arg.startswith("--outfile="))
            Path(output).write_bytes(b"".join(inventory._encode(row) for row in rows))
            return SimpleNamespace(returncode=0)
        return original(argv, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(publication.run_usage.subprocess, "run", command)
        patch.setenv("LUSTRE_DLM_REVISION", "a" * 40)
        latest = publication.run_usage.run(SimpleNamespace(
            root=str(value.root), inventory_dir=str(value.root / ".gbi" / "inventory"),
            output=str(value.root / ".gbi" / "usage.sqlite3"), fss_usage=None,
            stat_command=str(value.root / "synthetic-stat"), publisher=None,
            threads=1, processes=1, nodes=1, parquet=parquet,
            nightly_run_id=str(uuid4()) if parquet else None,
        ))
    previous = json.loads(latest.read_bytes())
    value.receipt["snapshot_at"] = previous["snapshot_at"]
    value.receipt["roots"][0]["snapshot_at"] = previous["snapshot_at"]
    save_receipt(value)
    return latest, previous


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


@pytest.mark.parametrize("partial,parquet", [(False, False), (True, False), (False, True)])
def test_real_legacy_writer_transitions_under_exact_digest_without_losing_old_files(
            tmp_path, monkeypatch, partial, parquet
        ):
    value = prepared(tmp_path)
    latest, previous = legacy_pointer(value, monkeypatch, partial=partial, parquet=parquet)
    assert "schema_version" not in previous and "uid" not in previous
    assert previous["report_status"] == ("partial" if partial else "complete")
    kept = {Path(previous[key]): Path(previous[key]).read_bytes()
            for key in ("inventory", "report", *(["parquet"] if parquet else []))}
    before = latest.read_bytes()
    with pytest.raises(ValueError, match="changed since"):
        publish(value)
    assert latest.read_bytes() == before
    with (latest.parent / ".collection.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            publish(value, pointer_sha(latest))
    publish(value, pointer_sha(latest))
    current = json.loads(latest.read_bytes())
    assert current["schema_version"] == 3 and current["uid"] == os.getuid()
    assert current["receipt"] == value.reference
    assert Path(current["inventory"]).read_bytes() == value.jsonl.read_bytes()
    assert Path(current["parquet"]).read_bytes() == value.parquet.read_bytes()
    assert all(path.read_bytes() == raw for path, raw in kept.items())
    assert publish(value, hashlib.sha256(before).hexdigest()) == latest


@pytest.mark.parametrize("change", [
    "revision", "schema", "uid", "root", "report_status", "report_snapshot", "lifecycle_version",
    "count", "dated_name", "outside", "missing", "symlink", "hardlink", "shared", "newer",
])
def test_malformed_foreign_or_newer_legacy_pointer_remains_untouched(tmp_path, monkeypatch, change):
    value = prepared(tmp_path)
    latest, previous = legacy_pointer(value, monkeypatch)
    source = Path(previous["inventory"])
    original = source.read_bytes()
    if change == "revision":
        previous["revision"] = "unknown"
    elif change == "schema":
        previous["schema_version"] = 4
    elif change == "uid":
        previous["uid"] = os.getuid() + 1
    elif change == "root":
        previous["root"] = str(value.root.parent / "bob")
    elif change == "report_status":
        previous["report_status"] = "partial"
    elif change == "report_snapshot":
        previous["report_snapshot_at"] = "2026-01-01T00:00:00Z"
    elif change == "lifecycle_version":
        previous.update(report_nightly_run_id=str(uuid4()), report_lifecycle_schema_version="1",
                        report_inventory_schema_version="3")
    elif change == "count":
        previous["report_entries"] = -1
    elif change == "dated_name":
        previous["inventory"] = str(source.with_name("lustre-unrelated.jsonl"))
    elif change == "outside":
        previous["inventory"] = str(value.jsonl.with_name(source.name))
        Path(previous["inventory"]).write_bytes(original)
        Path(previous["inventory"]).chmod(0o600)
    elif change == "missing":
        source.unlink()
    elif change == "symlink":
        source.unlink()
        source.symlink_to(value.jsonl)
    elif change == "hardlink":
        os.link(source, source.with_suffix(".alias"))
    elif change == "shared":
        source.chmod(0o644)
    else:
        value.receipt["snapshot_at"] = (
            publication._stamp(previous["snapshot_at"]) - timedelta(seconds=1)
        ).isoformat()
        value.receipt["roots"][0]["snapshot_at"] = value.receipt["snapshot_at"]
        save_receipt(value)
    publication.run_usage.write_manifest(latest, previous)
    before = latest.read_bytes()
    with pytest.raises((ValueError, FileNotFoundError)):
        publish(value, pointer_sha(latest))
    assert latest.read_bytes() == before
    assert not list(latest.parent.glob(".publish-*"))
    assert not list(latest.parent.glob("*.parquet"))
    if change not in {"missing", "symlink"}:
        assert source.read_bytes() == original


@pytest.mark.parametrize("parquet", [False, True])
def test_normal_usage_keeps_v3_pointer_and_returns_unchanged_completion_payload(tmp_path, monkeypatch, parquet):
    value = prepared(tmp_path)
    latest = publish(value)
    before = latest.read_bytes()
    current = json.loads(before)
    original_pair = {Path(current[key]): Path(current[key]).read_bytes() for key in ("inventory", "parquet")}
    output = value.root / ".gbi" / "usage.sqlite3"
    output.write_bytes(b"previous report")
    bridge, result = legacy_pointer(value, monkeypatch, parquet=parquet)
    assert bridge == latest.with_name("usage-latest.json")
    assert latest.read_bytes() == before
    assert all(path.read_bytes() == raw for path, raw in original_pair.items())
    assert result["status"] == result["report_status"] == "complete"
    assert (result["root"], result["report"]) == (str(value.root), str(output))
    assert result["report_entries"] == "2" and result["report_apparent_bytes"] == "7"
    assert "schema_version" not in result and "uid" not in result
    assert Path(result["inventory"]).is_file()
    with closing(sqlite3.connect(output)) as db:
        metadata = dict(db.execute("SELECT * FROM metadata"))
        assert metadata["root"] == result["root"] and metadata["owner_uid"] == str(os.getuid())
        assert metadata["source"] == result["inventory"]
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    # A later usage refresh replaces the one stable bridge, never the v3 pointer.
    repeated, _ = legacy_pointer(value, monkeypatch, parquet=parquet)
    assert repeated == bridge and latest.read_bytes() == before


@pytest.mark.parametrize("change", ["uid", "commitment", "root", "schema", "receipt", "pair", "shared"])
def test_usage_refuses_invalid_v3_before_scanning_or_replacing_sqlite(tmp_path, monkeypatch, change):
    value = prepared(tmp_path)
    latest = publish(value)
    current = json.loads(latest.read_bytes())
    output = value.root / ".gbi" / "usage.sqlite3"
    output.write_bytes(b"retained report")
    if change == "uid":
        current["uid"] += 1
    elif change == "commitment":
        current["inventory_manifest_sha256"] = "a" * 64
    elif change == "root":
        current["root"] += "/other"
    elif change == "schema":
        current["schema_version"] = 4
    elif change == "receipt":
        del current["receipt"]
    elif change == "pair":
        Path(current["parquet"]).unlink()
    else:
        Path(current["parquet"]).chmod(0o644)
    publication.run_usage.write_manifest(latest, current)
    before = latest.read_bytes()
    with pytest.raises((ValueError, FileNotFoundError)):
        legacy_pointer(value, monkeypatch)
    assert latest.read_bytes() == before and output.read_bytes() == b"retained report"
    assert not latest.with_name("usage-latest.json").exists()


@pytest.mark.parametrize("adopted", [False, True])
def test_usage_cli_stdout_identifies_the_actual_legacy_completion_file(tmp_path, adopted):
    value = prepared(tmp_path)
    latest = publish(value) if adopted else value.root / ".gbi" / "inventory" / "latest.json"
    before = latest.read_bytes() if adopted else None
    row = inventory._read(value.jsonl.read_bytes().splitlines()[0])
    raw = inventory._encode({**row, "path": str(value.root), "name": value.root.name,
                             "st_mode": 0o40700, "st_size": 0}) + inventory._encode(row)
    scanner = tmp_path / "synthetic-stat"
    scanner.write_text(
        f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\n"
        "output = next(arg.removeprefix('--outfile=') for arg in sys.argv if arg.startswith('--outfile='))\n"
        f"Path(output).write_bytes({raw!r})\n"
    )
    scanner.chmod(0o700)
    result = subprocess.run([
        sys.executable, "pipelines/run_usage.py", "--root", str(value.root),
        "--inventory-dir", str(latest.parent), "--output", str(value.root / ".gbi" / "usage.sqlite3"),
        "--stat-command", str(scanner),
    ], cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    completion = latest.with_name("usage-latest.json") if adopted else latest
    assert result.stdout == str(completion) + "\n"
    assert str(value.root / ".gbi" / "usage.sqlite3") in result.stderr
    payload = json.loads(completion.read_bytes())
    assert payload["report_status"] == "complete" and payload["root"] == str(value.root)
    assert payload["report_entries"] == "2" and payload["report_apparent_bytes"] == "7"
    if adopted:
        assert latest.read_bytes() == before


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
