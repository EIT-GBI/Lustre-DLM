"""Mapped-root collection through the normal runner with synthetic stat streams."""

import base64
import errno
import hashlib
import json
import os
import sqlite3
import stat
import subprocess
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_publish_inventory import prepared, publish

from pipelines import owner_roots, run_usage

PERSONAL = "/mnt/lustre/users/alice"
PROJECT = "/mnt/lustre/projects/Project α"
SHARED = "/mnt/lustre/shared/team"
RUN = "00000000-0000-4000-8000-000000000015"
OLD = 1_000_000_000_000_000_001


def entry(path, **overrides):
    return {
        "name": Path(path).name, "path": path, "code": 0, "st_size": 7,
        "st_mode": stat.S_IFREG | 0o640, "st_uid": os.getuid(), "st_gid": os.getgid(),
        "st_nlink": 1, "st_ino": (1 << 64) - 1,
        "st_atime": OLD / 10**9, "st_mtime": OLD / 10**9, "st_ctime": OLD / 10**9,
        "st_atime_ns": OLD, "st_mtime_ns": OLD - 1, "st_ctime_ns": OLD - 2,
        **overrides,
    }


@pytest.fixture
def world(tmp_path, monkeypatch):
    personal = tmp_path / "personal"
    personal.mkdir(mode=0o700)
    monkeypatch.setitem(globals(), "PERSONAL", str(personal))
    monkeypatch.setattr(owner_roots.tempfile, "tempdir", str(tmp_path))
    roots = {
        root: [entry(root, st_mode=stat.S_IFDIR | 0o750), entry(root + "/old")]
        for root in (PERSONAL, PROJECT, SHARED)
    }
    calls = []
    unavailable = set()
    failed = set()
    spool = tmp_path / "records" / "310" / "input"
    spool.mkdir(mode=0o700, parents=True)
    monkeypatch.setenv("SLURM_JOB_ID", "310")
    monkeypatch.setattr(run_usage, "RECORDS_ROOT", tmp_path / "records")
    monkeypatch.setattr(run_usage, "revision", lambda _: "fixture-revision")

    def identity(root, personal):
        if str(root) in unavailable:
            raise PermissionError(errno.EACCES, "denied")
        return 1, 2

    def scan(argv, **_kwargs):
        root = next(arg.removeprefix("--prefix=") for arg in argv if arg.startswith("--prefix="))
        output = Path(next(arg.removeprefix("--outfile=") for arg in argv if arg.startswith("--outfile=")))
        calls.append((root, output))
        output.write_text("".join(json.dumps(row) + "\n" for row in roots[root]), encoding="utf-8")
        if root in failed:
            raise subprocess.CalledProcessError(1, argv)
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(owner_roots, "root_identity", identity)
    monkeypatch.setattr(owner_roots.subprocess, "run", scan)
    args = SimpleNamespace(
        root=PERSONAL, additional_root=[PROJECT, SHARED], nightly_run_id=RUN, stage_records=True,
        inventory_dir=str(tmp_path / "inventory"), output=str(personal / ".gbi" / "usage.sqlite3"),
        legacy_inventory_dir=str(personal / ".gbi" / "inventory"),
        fss_usage=None, fss_carry_forward=False, stat_command=str(tmp_path / "stat_srun"),
        threads=4, processes=1, nodes=1,
    )
    return SimpleNamespace(args=args, roots=roots, unavailable=unavailable, failed=failed,
                           calls=calls, spool=spool, base=tmp_path)


def collect(world):
    return json.loads(run_usage.run(world.args).read_text())


def test_mixed_uid_roots_share_one_sealed_report_and_keep_personal_totals(world):
    contributor = os.getuid() + 1
    world.roots[PROJECT].append(entry(PROJECT + "/contributor", st_uid=contributor, st_gid=5678))
    world.roots[SHARED].append(entry(SHARED + "/other", st_uid=contributor, st_gid=6789))
    world.roots[PERSONAL].append(entry(PERSONAL + "/foreign", st_uid=contributor))
    fss = world.base / "fss.json"
    fss.write_text(json.dumps({"owner_uid": os.getuid(), "observed_at": "2026-01-01T00:00:00Z",
                               "used_bytes": 123, "limit_bytes": 456}))
    world.args.fss_usage = str(fss)
    manifest = collect(world)
    assert [root for root, _ in world.calls] == [PERSONAL, PROJECT, SHARED]
    assert all(path.parent != Path(root) for root, path in world.calls)
    assert manifest["root"] == PERSONAL and manifest["report_status"] == "complete"
    assert manifest["records_stage_status"] == "staged"
    assert manifest["legacy_report_status"] == "published"
    assert [row["status"] for row in manifest["records_roots"]] == ["complete"] * 3
    assert (manifest["report_entries"], manifest["report_apparent_bytes"]) == ("3", "21")
    assert (manifest["report_nightly_run_id"], manifest["report_lifecycle_schema_version"],
            manifest["report_inventory_schema_version"]) == (RUN, "1", "2")
    with closing(sqlite3.connect(world.spool / "usage.sqlite3")) as db:
        metadata = dict(db.execute("SELECT * FROM metadata"))
        assert metadata["fss_used_bytes"] == "123" and metadata["fss_limit_bytes"] == "456"
        assert db.execute("SELECT apparent_bytes, entries FROM directories WHERE path='.'").fetchone() == (21, 3)
        rows = {path: (root, uid, gid, inode, atime) for path, root, uid, gid, inode, atime in
                db.execute("SELECT path, root_path, uid, gid, inode, atime FROM lifecycle_files")}
        assert PERSONAL + "/foreign" not in rows
        assert rows[PROJECT + "/contributor"][:3] == (PROJECT, contributor, 5678)
        assert rows[SHARED + "/other"][:3] == (SHARED, contributor, 6789)
        assert rows[PROJECT + "/contributor"][3:] == (-1, "2001-09-09T01:46:40.000000001Z")
        assert set(db.execute("SELECT root_path, status FROM lifecycle_roots")) == {
            (PERSONAL, "complete"), (PROJECT, "complete"), (SHARED, "complete"),
        }
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    marker = json.loads((world.spool / "complete.json").read_text())
    assert (marker["schema_version"], marker["run_id"], marker["uid"], marker["job_id"]) == (1, RUN, os.getuid(), 310)
    for kind, name in {"usage": "usage.sqlite3", "inventory": "inventory.jsonl"}.items():
        raw = (world.spool / name).read_bytes()
        assert marker["files"][kind] == {"bytes": len(raw), "sha256": base64.b64encode(hashlib.sha256(raw).digest()).decode()}
        assert stat.S_IMODE((world.spool / name).stat().st_mode) == 0o600
    with closing(sqlite3.connect(world.args.output)) as db:
        assert db.execute("SELECT apparent_bytes, entries FROM directories WHERE path='.'").fetchone() == (21, 3)
        assert db.execute("SELECT path FROM lifecycle_files").fetchall() == [(PERSONAL + "/old",)]
        assert "root_path" not in {row[1] for row in db.execute("PRAGMA table_info(lifecycle_files)")}
        assert dict(db.execute("SELECT * FROM metadata"))["fss_used_bytes"] == "123"
    raw = [json.loads(line) for line in (world.spool / "inventory.jsonl").read_text().splitlines()]
    assert len(raw) == 9 and {row["st_uid"] for row in raw} == {os.getuid(), contributor}


def test_denied_root_and_partial_root_do_not_hide_complete_personal_coverage(world):
    world.unavailable.add(SHARED)
    world.roots[PROJECT].append(entry(PROJECT + "/denied", code=errno.EACCES, st_mode=stat.S_IFDIR | 0o700))
    manifest = collect(world)
    assert manifest["records_roots"][-1] == {"root": SHARED, "snapshot_at": None, "status": "unavailable"}
    assert [row["status"] for row in manifest["records_roots"]] == ["complete", "partial", "unavailable"]
    assert manifest["records_stage_status"] == "staged"
    assert [root for root, _ in world.calls] == [PERSONAL, PROJECT]


def test_team_only_recipient_retains_old_personal_report_and_fss_observation(world):
    world.unavailable.add(PERSONAL)
    output = Path(world.args.output)
    output.parent.mkdir()
    with closing(sqlite3.connect(output)) as db:
        db.execute("CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT)")
        db.executemany("INSERT INTO metadata VALUES (?, ?)", [
            ("owner_uid", str(os.getuid())), ("fss_used_bytes", "123"),
            ("fss_observed_at", "2026-01-01T00:00:00+00:00"),
        ])
        db.commit()
    previous = output.read_bytes()
    legacy_dir = Path(world.args.legacy_inventory_dir)
    legacy_dir.mkdir()
    (legacy_dir / "latest.json").write_bytes(b"previous personal manifest\n")
    (legacy_dir / "lustre-old.jsonl").write_bytes(b"previous personal raw\n")
    previous_legacy = {path: path.read_bytes() for path in legacy_dir.iterdir()}
    world.args.fss_carry_forward = True
    manifest = collect(world)
    assert output.read_bytes() == previous
    assert {path: path.read_bytes() for path in legacy_dir.iterdir()} == previous_legacy
    assert manifest["report_status"] == "unavailable"
    assert manifest["legacy_report_status"] == "retained"
    assert manifest["records_stage_status"] == "staged"
    assert manifest["records_roots"][0] == {"root": PERSONAL, "snapshot_at": None, "status": "unavailable"}
    assert "report_entries" not in manifest and "report_apparent_bytes" not in manifest
    with closing(sqlite3.connect(world.spool / "usage.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM directories").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM lifecycle_files").fetchone() == (2,)
        metadata = dict(db.execute("SELECT * FROM metadata"))
        assert metadata["status"] == "unavailable" and metadata["snapshot_at"] == ""
        assert metadata["fss_used_bytes"] == "123" and "fss_lookup_failed_at" in metadata


def test_team_only_recipient_keeps_fresh_uid_bound_fss_without_personal_output(world):
    world.unavailable.add(PERSONAL)
    fss = world.base / "fss.json"
    fss.write_text(json.dumps({"owner_uid": os.getuid(), "observed_at": "2026-01-01T00:00:00Z",
                               "used_bytes": 123}))
    world.args.fss_usage = str(fss)
    manifest = collect(world)
    assert manifest["legacy_report_status"] == "retained"
    assert not Path(world.args.output).parent.exists()
    with closing(sqlite3.connect(world.spool / "usage.sqlite3")) as db:
        metadata = dict(db.execute("SELECT * FROM metadata"))
        assert metadata["fss_used_bytes"] == "123"
        assert metadata["fss_observed_at"] == manifest["report_fss_observed_at"]
        assert "entries" not in metadata and "apparent_bytes" not in metadata


@pytest.mark.parametrize("failure", ["scan", "malformed", "unrelated", "missing_root", "duplicate"])
def test_failed_root_discards_its_rows_and_raw_input_while_other_roots_continue(world, failure):
    if failure == "scan":
        world.failed.add(PROJECT)
    elif failure == "malformed":
        world.roots[PROJECT].append(entry(PROJECT + "/bad", st_uid=None))
    elif failure == "unrelated":
        world.roots[PROJECT].append(entry("/mnt/lustre/projects/other/secret"))
    elif failure == "missing_root":
        del world.roots[PROJECT][0]
    else:
        world.roots[PROJECT].append(world.roots[PROJECT][1])
    manifest = collect(world)
    assert [row["status"] for row in manifest["records_roots"]] == ["complete", "partial", "complete"]
    with closing(sqlite3.connect(world.spool / "usage.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM lifecycle_files WHERE root_path=?", (PROJECT,)).fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM lifecycle_files").fetchone() == (2,)
    assert PROJECT.encode() not in (world.spool / "inventory.jsonl").read_bytes()
    assert not list(Path(world.args.inventory_dir).glob(".lustre-*.jsonl"))


def test_no_available_roots_cannot_claim_staged_records(world):
    world.unavailable.update(world.roots)
    manifest = collect(world)
    assert not world.calls
    assert manifest["records_stage_status"] == "incomplete"
    assert manifest["report"] is None
    assert not (world.spool / "complete.json").exists()
    assert not Path(world.args.output).exists()


def test_legacy_write_failure_does_not_prevent_sealed_records(world, monkeypatch):
    def full(*_args):
        raise OSError(errno.EDQUOT, "quota exceeded")
    monkeypatch.setattr(owner_roots, "publish_legacy", full)
    manifest = collect(world)
    assert manifest["legacy_report_status"] == "failed"
    assert manifest["records_stage_status"] == "staged"


def test_staging_failure_is_not_reported_as_a_sealed_publication(world, monkeypatch):
    monkeypatch.setattr(run_usage, "MAX_RECORD_BYTES", 2)
    manifest = collect(world)
    assert manifest["records_stage_status"] == "failed" and manifest["report"] is None
    assert manifest["legacy_report_status"] == "published"
    assert not (world.spool / "complete.json").exists()


def test_normal_cli_accepts_repeated_additional_roots(world, monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", [
        "lustre-dlm-usage", "--root", PERSONAL, "--inventory-dir", world.args.inventory_dir,
        "--output", world.args.output, "--additional-root", PROJECT, "--additional-root", SHARED,
        "--legacy-inventory-dir", world.args.legacy_inventory_dir,
        "--nightly-run-id", RUN, "--stage-records", "--stat-command", world.args.stat_command,
    ])
    assert run_usage.main() == 0
    assert json.loads(Path(capsys.readouterr().out.strip()).read_text())["records_stage_status"] == "staged"


@pytest.mark.parametrize("root", [
    "/mnt/lustre/projects", "/mnt/lustre/shared/x/y", "/mnt/lustre/projects/../x",
    "/mnt/lustre/projects/./x", "/mnt/lustre/projects/x/", "/mnt/lustre/projects//x",
    "/mnt/lustre/projects/.gbi-hidden", "/mnt/lustre/shared/a\nb", "relative",
    "/mnt/lustre/users/alice", "/mnt/lustre/projects/..",
])
def test_invalid_root_policy_fails_before_any_scan(world, root):
    world.args.additional_root = [root]
    with pytest.raises(ValueError, match="canonical project/shared roots"):
        collect(world)
    assert not world.calls


def test_root_alias_and_foreign_personal_owner_are_unavailable(tmp_path, monkeypatch):
    target = tmp_path / "real"
    target.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(target, target_is_directory=True)
    with pytest.raises(ValueError, match="canonical"):
        owner_roots.root_identity(alias, personal=False)
    assert owner_roots.root_identity(target, personal=False) == (target.stat().st_dev, target.stat().st_ino)
    actual_uid = os.getuid()
    monkeypatch.setattr(owner_roots.os, "getuid", lambda: actual_uid + 1)
    with pytest.raises(ValueError, match="canonical"):
        owner_roots.root_identity(target, personal=True)
    assert owner_roots.root_identity(target, personal=False) == (target.stat().st_dev, target.stat().st_ino)


def test_duplicate_root_or_missing_records_context_cannot_start_a_scan(world):
    world.args.additional_root = [PROJECT, PROJECT]
    with pytest.raises(ValueError, match="distinct"):
        collect(world)
    world.args.additional_root = [PROJECT]
    world.args.stage_records = False
    with pytest.raises(ValueError, match="stage-records"):
        collect(world)
    assert not world.calls


def test_mapped_scan_preserves_exclusions_without_filtering_contributor_uid(world):
    for name in (".gbi-secrets/a", "containers/image", ".prefect-dev/a"):
        world.roots[PROJECT].append(entry(PROJECT + "/" + name, st_uid=os.getuid() + 1))
    world.roots[PROJECT].append(entry(PROJECT + "/projects/ordinary", st_uid=os.getuid() + 1))
    world.roots[PROJECT].append(entry(PROJECT + "/hardlink", st_uid=os.getuid() + 1, st_nlink=2))
    collect(world)
    with closing(sqlite3.connect(world.spool / "usage.sqlite3")) as db:
        assert set(db.execute("SELECT path, skip_reason FROM lifecycle_files WHERE root_path=?", (PROJECT,))) == {
            (PROJECT + "/old", None), (PROJECT + "/projects/ordinary", None),
            (PROJECT + "/hardlink", "multiple_links"),
        }


@pytest.mark.parametrize("field", ["inventory_dir", "output", "legacy_inventory_dir"])
def test_output_paths_cannot_write_into_mapped_storage(world, field):
    setattr(world.args, field, PROJECT + "/private")
    with pytest.raises(ValueError, match="outside project/shared roots"):
        collect(world)
    assert not world.calls


def test_legacy_bytes_never_receive_mapped_paths_or_combined_metadata(world):
    marker = "WITHDRAWN_PROJECT_MARKER_4d129b91"
    world.roots[PROJECT].append(entry(PROJECT + "/" + marker, st_uid=os.getuid() + 1))
    manifest = collect(world)
    assert manifest["legacy_report_status"] == "published"
    assert [root for root, _ in world.calls] == [PERSONAL, PROJECT, SHARED]
    # Positive controls prove the marker reached both combined formats.
    assert marker.encode() in (world.spool / "usage.sqlite3").read_bytes()
    assert marker.encode() in (world.spool / "inventory.jsonl").read_bytes()
    legacy_dir = Path(world.args.legacy_inventory_dir)
    legacy = json.loads((legacy_dir / "latest.json").read_text())
    assert legacy["root"] == PERSONAL and "records_roots" not in legacy
    assert "records_stage_status" not in legacy
    assert Path(legacy["inventory"]).parent == legacy_dir
    raw = [json.loads(line) for line in Path(legacy["inventory"]).read_text().splitlines()]
    assert len(raw) == 2 and all(Path(row["path"]).is_relative_to(PERSONAL) for row in raw)
    for path in Path(PERSONAL).rglob("*"):
        if path.is_file():
            content = path.read_bytes()
            assert marker.encode() not in content
            assert b"/mnt/lustre/projects/" not in content
            assert b"/mnt/lustre/shared/" not in content
    with closing(sqlite3.connect(world.args.output)) as db:
        metadata = dict(db.execute("SELECT * FROM metadata"))
        assert metadata["source"] == legacy["inventory"]
        assert db.execute("SELECT name FROM sqlite_master WHERE name='lifecycle_roots'").fetchone() is None


def test_mapped_normal_entry_keeps_v3_and_refreshes_personal_usage(world):
    value = prepared(world.base, root=Path(PERSONAL))
    latest = publish(value)
    before = latest.read_bytes()
    current = json.loads(before)
    pair = {Path(current[key]): Path(current[key]).read_bytes() for key in ("inventory", "parquet")}
    result = collect(world)
    assert result["legacy_report_status"] == "published"
    assert result["records_stage_status"] == "staged"
    assert latest.read_bytes() == before
    assert all(path.read_bytes() == raw for path, raw in pair.items())
    usage = json.loads(latest.with_name("usage-latest.json").read_bytes())
    assert usage["report_status"] == "complete" and usage["root"] == PERSONAL
    assert usage["report"] == world.args.output and "schema_version" not in usage
    assert usage["report_entries"] == "2" and usage["report_apparent_bytes"] == "14"
    with closing(sqlite3.connect(world.args.output)) as db:
        metadata = dict(db.execute("SELECT * FROM metadata"))
        assert metadata["source"] == usage["inventory"]
        assert db.execute("SELECT path FROM lifecycle_files").fetchall() == [(PERSONAL + "/old",)]
        assert "root_path" not in {row[1] for row in db.execute("PRAGMA table_info(lifecycle_files)")}


def test_invalid_v3_blocks_personal_replacement_but_keeps_sealed_mapped_result(world):
    value = prepared(world.base, root=Path(PERSONAL))
    latest = publish(value)
    current = json.loads(latest.read_bytes())
    current["inventory_manifest_sha256"] = "a" * 64
    run_usage.write_manifest(latest, current)
    before = latest.read_bytes()
    output = Path(world.args.output)
    output.write_bytes(b"previous ordinary usage")
    result = collect(world)
    assert result["legacy_report_status"] == "failed"
    assert result["records_stage_status"] == "staged"
    assert latest.read_bytes() == before and output.read_bytes() == b"previous ordinary usage"
    assert not latest.with_name("usage-latest.json").exists()


def test_omitted_legacy_option_retains_every_personal_file(world):
    legacy = Path(world.args.legacy_inventory_dir)
    legacy.mkdir(mode=0o700, parents=True)
    files = {
        Path(world.args.output): b"existing personal report",
        legacy / "latest.json": b"existing personal manifest",
        legacy / "lustre-old.jsonl": b"existing personal inventory",
    }
    for path, value in files.items():
        path.write_bytes(value)
    world.args.legacy_inventory_dir = None
    manifest = collect(world)
    assert manifest["legacy_report_status"] == "retained"
    assert manifest["records_stage_status"] == "staged"
    assert {path: path.read_bytes() for path in files} == files


def test_combined_inventory_cannot_use_personal_legacy_location(world):
    world.args.inventory_dir = world.args.legacy_inventory_dir
    with pytest.raises(ValueError, match="job-local temporary"):
        collect(world)
    assert not world.calls


@pytest.mark.parametrize("outside", [False, True])
def test_legacy_destination_symlink_cannot_overwrite_its_target(world, outside):
    output = Path(world.args.output)
    output.parent.mkdir()
    target = (world.base if outside else output.parent) / "untouched.sqlite3"
    target.write_bytes(b"unchanged target")
    output.symlink_to(target)
    with pytest.raises(ValueError, match="without aliases"):
        collect(world)
    assert output.is_symlink() and target.read_bytes() == b"unchanged target"
    assert not world.calls


def test_legacy_paths_cannot_leave_the_personal_root(world):
    world.args.legacy_inventory_dir = str(world.base / "someone-else" / "inventory")
    with pytest.raises(ValueError, match="beneath the personal root"):
        collect(world)
    assert not world.calls
