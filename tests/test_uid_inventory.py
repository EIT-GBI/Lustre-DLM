"""Private root captures become exact actual-UID pairs, never owner guesses."""

import base64
import copy
import hashlib
import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from pipelines import run_usage, uid_inventory

ALICE = "/mnt/lustre/users/alice"
BOB = "/mnt/lustre/users/bob"
PROJECT = "/mnt/lustre/projects/example"
SHARED = "/mnt/lustre/shared/unavailable"
RUN = "00000000-0000-4000-8000-000000000015"


def row(root, name, uid, **values):
    return {
        "path": f"{root}/{name}", "name": name, "code": 0,
        "st_uid": uid, "st_gid": 150099, "st_size": 7,
        "st_atime": 1700000000.0, "st_mtime": 1700000000.0,
        "st_ctime": 1700000000.0, "st_atime_ns": 1700000000000000001,
        "st_mtime_ns": 1700000000000000002, "st_ctime_ns": 1700000000000000003,
        "st_mode": 33184, "st_ino": 2**64 - 1, "st_nlink": 1, **values,
    }


def description(path):
    content = path.read_bytes()
    return {"path": str(path), "bytes": len(content),
            "sha256": base64.b64encode(hashlib.sha256(content).digest()).decode()}


def plan(tmp_path, roots=None, recipients=None):
    if roots is None:
        roots = [
            (ALICE, [row(ALICE, "bobs-file", 150002), row(ALICE, "root-file", 0)]),
            (BOB, [row(BOB, "alice α\nfile", 150001)] * 2),
            (PROJECT, [row(PROJECT, "alice-file", 150001), row(PROJECT, "bob-file", 150002)]),
        ]
    captures = []
    for index, (root, rows) in enumerate(roots):
        source = tmp_path.resolve() / f"source-{index}.jsonl"
        content = b"\n".join(json.dumps(item, ensure_ascii=False).encode() for item in rows)
        source.write_bytes(content)
        source.chmod(0o600)
        captures.append({
            "root": root, "status": "complete", "snapshot_at": "2026-12-17T00:00:00Z",
            "scan_run_id": RUN, "job_id": 100 + index, "execution_uid": 10001 + index,
            "root_identity": {"device": 71, "inode": 1000 + index},
            "inventory": description(source),
        })
    return {
        "schema_version": 1, "record_type": "lustre-root-captures",
        "nightly_run_id": RUN, "job_id": 300, "execution_uid": os.getuid(),
        "expected_roots": [root for root, _ in roots], "roots": captures,
        "recipients": recipients if recipients is not None else [
            {"owner": "alice", "uid": 150001, "root": ALICE},
            {"owner": "bob", "uid": 150002, "root": BOB},
        ],
    }


def result(tmp_path, value):
    manifest = uid_inventory.write_uid_pairs(value, tmp_path.resolve() / "output")
    return json.loads(manifest.read_text())


def rows(pair):
    jsonl = [json.loads(line) for line in Path(pair["inventory"]["path"]).read_text().splitlines()]
    with duckdb.connect() as db:
        data = db.read_parquet(pair["parquet"]["path"])
        restored = [{
            name: json.loads(value) if str(kind) == "JSON" and value is not None else value
            for name, kind, value in zip(data.columns, data.types, values)
        } for values in data.fetchall()]
    fingerprint = lambda items: Counter(json.dumps(item, sort_keys=True) for item in items)
    assert fingerprint(jsonl) == fingerprint(restored)
    assert len(jsonl) == pair["entries"]
    return jsonl


def test_mixed_roots_partition_actual_uid_and_preserve_every_raw_byte(tmp_path):
    value = plan(tmp_path)
    original = copy.deepcopy(value)
    raw = [Path(item["inventory"]["path"]).read_bytes() for item in value["roots"]]
    observed = result(tmp_path, value)
    assert value == original
    assert observed["record_type"] == "lustre-uid-inventory"
    assert observed["schema_version"] == 1
    assert observed["inventory_schema_version"] == 3
    assert observed["coverage_status"] == "complete"
    assert [item["entries"] for item in observed["recipients"]] == [3, 2]
    alice, bob = map(rows, observed["recipients"])
    assert {item["st_uid"] for item in alice} == {150001}
    assert {item["st_uid"] for item in bob} == {150002}
    assert {item["source_root"] for item in alice} == {BOB, PROJECT}
    assert {item["source_root"] for item in bob} == {ALICE, PROJECT}
    assert alice[0] == alice[1]
    assert alice[0]["last_used"] == 1700000000000000003
    assert alice[0]["st_ino"] == 2**64 - 1
    for index, item in enumerate(observed["roots"]):
        assert Path(item["inventory"]["path"]).read_bytes() == raw[index]
        assert Path(item["source_inventory"]["path"]).read_bytes() == raw[index]
        assert description(Path(item["inventory"]["path"])) == item["inventory"]
        assert item["job_id"] == 100 + index
        assert item["execution_uid"] == 10001 + index
        binding = value["roots"][index] | {"inventory": {
            key: item["inventory"][key] for key in ("bytes", "sha256")
        }}
        canonical = json.dumps(binding, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        assert item["capture_id"] == hashlib.sha256(canonical).hexdigest()
    assert observed["roots"][0]["counts"]["deferred_uid"] == 1
    for path in (tmp_path / "output").rglob("*"):
        assert path.stat().st_mode & 0o777 == (0o700 if path.is_dir() else 0o600)


def test_known_uid_errors_kept_unknown_uid_errors_service_only_and_other_roots_complete(tmp_path):
    value = plan(tmp_path)
    source = Path(value["roots"][2]["inventory"]["path"])
    extra = [
        row(PROJECT, "known-error", 150001, code=13, st_ctime_ns=None),
        {"path": PROJECT + "/unreadable", "code": 13},
        row(PROJECT, "unknown-user", 999999),
    ]
    original = source.read_bytes() + b"\n" + b"\n".join(json.dumps(item).encode() for item in extra)
    source.write_bytes(original)
    value["roots"][2]["inventory"] = description(source)
    observed = result(tmp_path, value)
    assert observed["coverage_status"] == "partial"
    assert [item["status"] for item in observed["roots"]] == ["complete", "complete", "partial"]
    project = observed["roots"][2]
    assert project["declared_status"] == "complete"
    assert project["counts"] == {
        "records": 5, "partitioned": 3, "deferred_uid": 1,
        "invalid_records": 1, "errors": 2,
    }
    assert Path(project["inventory"]["path"]).read_bytes() == original
    error = next(item for item in rows(observed["recipients"][0]) if item["code"] == 13)
    assert error["st_uid"] == 150001 and error["last_used"] is None
    assert all(item["st_uid"] == 150002 for item in rows(observed["recipients"][1]))


def test_malformed_and_out_of_root_rows_preserved_only_in_raw_evidence(tmp_path):
    value = plan(tmp_path)
    source = Path(value["roots"][0]["inventory"]["path"])
    content = b"\n".join([
        source.read_bytes(), b"{broken}", b'{"st_uid":150001,"st_uid":150002}',
        json.dumps(row(BOB, "wrong-root", 150001)).encode(),
        json.dumps(row(ALICE, "../escape", 150001)).encode(),
        json.dumps(row(ALICE, "wrong-source", 150001, source_root=BOB)).encode(),
    ])
    source.write_bytes(content)
    value["roots"][0]["inventory"] = description(source)
    observed = result(tmp_path, value)
    first = observed["roots"][0]
    assert first["status"] == "partial"
    assert first["counts"]["invalid_records"] == 5
    assert Path(first["inventory"]["path"]).read_bytes() == content
    assert [item["entries"] for item in observed["recipients"]] == [3, 2]


@pytest.mark.parametrize("invalid", [None, True, 150001.0, "150001", -1, 2**32])
def test_invalid_uid_is_never_coerced_or_assigned_to_a_recipient(tmp_path, invalid):
    value = plan(tmp_path, [(ALICE, [row(ALICE, "invalid-owner", invalid)]), (BOB, [])])
    observed = result(tmp_path, value)
    assert [rows(item) for item in observed["recipients"]] == [[], []]
    assert observed["roots"][0]["status"] == "partial"
    captured = Path(observed["roots"][0]["inventory"]["path"])
    assert json.loads(captured.read_text())["st_uid"] == invalid


def test_explicit_unavailable_and_partial_roots_never_upgraded(tmp_path):
    value = plan(tmp_path)
    value["roots"][0]["status"] = "partial"
    value["expected_roots"].append(SHARED)
    value["roots"].append({
        "root": SHARED, "status": "unavailable", "snapshot_at": None,
        "scan_run_id": None, "job_id": None, "execution_uid": None,
        "root_identity": None, "inventory": None,
    })
    observed = result(tmp_path, value)
    assert observed["roots"][-1] == value["roots"][-1]
    assert observed["roots"][0]["status"] == "partial"
    assert observed["coverage_status"] == "partial"


@pytest.mark.parametrize("change", [
    lambda value: value["expected_roots"].append(ALICE),
    lambda value: value["expected_roots"].append(ALICE + "/nested"),
    lambda value: value["roots"][1].update(root=ALICE),
    lambda value: value["roots"][1].update(root_identity=value["roots"][0]["root_identity"]),
    lambda value: value["roots"].pop(),
    lambda value: value["recipients"].append(value["recipients"][0]),
    lambda value: value.update(execution_uid=os.getuid() + 1),
])
def test_reject_whole_root_duplication_overlap_or_identity_ambiguity(tmp_path, change):
    value = plan(tmp_path)
    change(value)
    with pytest.raises(ValueError):
        result(tmp_path, value)
    assert not (tmp_path / "output").exists()


@pytest.mark.parametrize("change", [
    lambda value: value["roots"][0]["inventory"].update(bytes=1),
    lambda value: value["roots"][0]["inventory"].update(sha256=base64.b64encode(bytes(32)).decode()),
    lambda value: value["roots"][1].update(inventory=value["roots"][0]["inventory"]),
])
def test_wrong_pins_or_repeated_capture_fail_without_partial_outputs(tmp_path, change):
    value = plan(tmp_path)
    change(value)
    with pytest.raises(ValueError):
        result(tmp_path, value)
    assert not (tmp_path / "output").exists()
    assert all(Path(item["inventory"]["path"]).exists() for item in value["roots"])


def test_empty_capture_publishes_empty_typed_pair_for_every_recipient(tmp_path):
    value = plan(tmp_path, [(ALICE, []), (BOB, [])])
    observed = result(tmp_path, value)
    assert [rows(item) for item in observed["recipients"]] == [[], []]
    assert observed["coverage_status"] == "complete"


def test_current_uid_change_is_reflected_without_directory_attribution(tmp_path):
    first = tmp_path / "first"
    first.mkdir(mode=0o700)
    value = plan(first)
    original = result(first, value)
    source = Path(value["roots"][1]["inventory"]["path"])
    content = [json.loads(line) | {"st_uid": 150002} for line in source.read_bytes().splitlines()]
    source.write_text("\n".join(json.dumps(item) for item in content))
    value["roots"][1]["inventory"] = description(source)
    second = tmp_path / "second"
    second.mkdir(mode=0o700)
    changed = result(second, value)
    assert [item["entries"] for item in original["recipients"]] == [3, 2]
    assert [item["entries"] for item in changed["recipients"]] == [1, 4]


def test_interleaved_many_uids_use_bounded_open_partitions(tmp_path, monkeypatch):
    monkeypatch.setattr(uid_inventory, "MAX_OPEN_PARTITIONS", 3)
    recipients = [{"owner": f"owner-{index}", "uid": 150000 + index, "root": ALICE}
                  for index in range(1, 21)]
    records = [row(ALICE, f"file-{index}-{item['uid']}", item["uid"])
               for index in range(6) for item in recipients]
    value = plan(tmp_path, [(ALICE, records)], recipients)
    write = uid_inventory._Partitions.write
    handles = []

    def bounded(self, uid, record):
        write(self, uid, record)
        handles.append(len(self.files))

    monkeypatch.setattr(uid_inventory._Partitions, "write", bounded)
    observed = result(tmp_path, value)
    assert max(handles) == 3
    assert [item["entries"] for item in observed["recipients"]] == [6] * 20
    assert all({record["st_uid"] for record in rows(item)} == {item["uid"]}
               for item in observed["recipients"])


def test_conversion_failure_cleans_only_new_batch_and_scratch(tmp_path, monkeypatch):
    value = plan(tmp_path)
    previous = tmp_path / "previous"
    previous.mkdir()
    (previous / "latest.json").write_text("keep previous")
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(uid_inventory.tempfile, "tempdir", str(scratch))

    def fail(*args, **kwargs):
        raise RuntimeError("conversion failed")

    monkeypatch.setattr(uid_inventory.inventory, "write_pair", fail)
    with pytest.raises(RuntimeError, match="conversion failed"):
        result(tmp_path, value)
    assert not (tmp_path / "output").exists()
    assert not list(scratch.iterdir())
    assert (previous / "latest.json").read_text() == "keep previous"
    assert all(Path(item["inventory"]["path"]).exists() for item in value["roots"])


def test_existing_output_never_replaced_or_removed(tmp_path):
    value = plan(tmp_path)
    original = result(tmp_path, value)
    before = (tmp_path / "output" / "complete.json").read_bytes()
    with pytest.raises(FileExistsError):
        result(tmp_path, value)
    assert (tmp_path / "output" / "complete.json").read_bytes() == before
    assert rows(original["recipients"][0])


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "public"])
def test_capture_files_must_be_private_and_unaliased(tmp_path, kind):
    value = plan(tmp_path)
    source = Path(value["roots"][0]["inventory"]["path"])
    if kind == "public":
        source.chmod(0o644)
    else:
        alias = tmp_path / "alias.jsonl"
        if kind == "symlink":
            alias.symlink_to(source)
        else:
            alias.hardlink_to(source)
        value["roots"][0]["inventory"]["path"] = str(alias)
    with pytest.raises(ValueError, match="private"):
        result(tmp_path, value)
    assert source.exists()
    assert not (tmp_path / "output").exists()


def test_capture_mutation_during_read_is_rejected(tmp_path, monkeypatch):
    value = plan(tmp_path)
    source = Path(value["roots"][0]["inventory"]["path"])
    write = uid_inventory._Partitions.write

    def mutate(self, uid, record):
        write(self, uid, record)
        source.touch()

    monkeypatch.setattr(uid_inventory._Partitions, "write", mutate)
    with pytest.raises(ValueError, match="changed"):
        result(tmp_path, value)
    assert not (tmp_path / "output").exists()


def test_runner_explicit_capture_mode_never_invokes_scan_or_sqlite(tmp_path, monkeypatch):
    value = plan(tmp_path)
    source = tmp_path.resolve() / "plan.json"
    source.write_text(json.dumps(value))
    source.chmod(0o600)

    def no_scan(*args, **kwargs):
        pytest.fail("capture partitioning must never invoke a scanner or SQLite publisher")

    monkeypatch.setattr(run_usage.subprocess, "run", no_scan)
    args = SimpleNamespace(root_captures=str(source), parquet=True,
                           inventory_dir=str(tmp_path.resolve() / "output"))
    manifest = run_usage.run(args)
    assert json.loads(manifest.read_text())["recipients"][0]["entries"] == 3
    args.parquet = False
    with pytest.raises(ValueError, match="explicit --parquet"):
        run_usage.run(args)
    args.parquet, args.root = True, ALICE
    with pytest.raises(ValueError, match="scan/publication"):
        run_usage.run(args)


def test_existing_runner_cli_accepts_explicit_no_scan_plan(tmp_path):
    value = plan(tmp_path)
    source = tmp_path.resolve() / "plan.json"
    source.write_text(json.dumps(value))
    source.chmod(0o600)
    directory = tmp_path.resolve() / "output"
    completed = subprocess.run([
        sys.executable, str(Path(run_usage.__file__)), "--root-captures", str(source),
        "--parquet", "--inventory-dir", str(directory),
    ], check=True, capture_output=True, text=True)
    assert completed.stdout.strip() == str(directory / "complete.json")
    assert json.loads((directory / "complete.json").read_text())["status"] == "complete"
