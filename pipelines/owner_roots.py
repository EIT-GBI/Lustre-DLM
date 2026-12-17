"""Collect explicitly mapped roots into one owner/job records handoff."""

import fcntl
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import uuid
from contextlib import closing, redirect_stdout
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

if __package__:
    from . import run_usage, usage
else:
    import run_usage
    import usage


def additional_roots(values):
    """Accept only distinct, immediate, canonical project/shared root names."""
    roots = []
    for value in values:
        path = PurePosixPath(value)
        if (str(path) != value or len(path.parts) != 5
                or path.parts[:3] != ("/", "mnt", "lustre")
                or path.parts[3] not in {"projects", "shared"}
                or path.name in {".", ".."} or path.name.startswith(".gbi")
                or not path.name.isprintable() or path in roots):
            raise ValueError("additional roots must be distinct canonical project/shared roots")
        roots.append(path)
    return [Path(root) for root in roots]


def root_identity(root, personal):
    """Reject aliases and non-directories; mapped roots need not belong to this UID."""
    info = root.stat(follow_symlinks=False)
    if (root.resolve(strict=True) != root or not stat.S_ISDIR(info.st_mode)
            or (personal and info.st_uid != os.getuid())):
        raise ValueError("root is not an eligible canonical directory")
    return info.st_dev, info.st_ino


def private_location(path):
    path = path.expanduser().absolute()
    if path.resolve().parts[:4] in {("/", "mnt", "lustre", "projects"),
                                    ("/", "mnt", "lustre", "shared")}:
        raise ValueError("reports and temporary files must be outside project/shared roots")
    return path


def legacy_locations(personal_root, inventory_dir, destination):
    for path in (inventory_dir, destination):
        if (path.resolve() != path or not path.is_relative_to(personal_root)
                or path == personal_root):
            raise ValueError("legacy paths must stay beneath the personal root without aliases")


def publish_usage_report(
            source, destination, root, snapshot, revision, args,
            *, before_replace=None,
        ):
    """Publish one personal capture and return the existing usage result fields."""
    with redirect_stdout(sys.stderr):
        result = usage.publish(SimpleNamespace(
            completed=True, input=str(source), root=str(root), output=str(destination),
            snapshot_at=snapshot, nightly_run_id=args.nightly_run_id,
            unused_days=90, notice_days=30, fss_usage=args.fss_usage,
            fss_carry_forward=getattr(args, "fss_carry_forward", False),
            strict_root=getattr(args, "strict_root", False),
        ), before_replace=before_replace)
    if result:
        raise ValueError("personal-only report publication failed")
    return {
        "status": "complete", "snapshot_at": snapshot,
        "published_at": datetime.now(UTC).isoformat(), "root": str(root),
        "inventory": str(source), "report": str(destination), "revision": revision,
        "report_bytes": destination.stat().st_size,
        **{f"report_{key}": value for key, value in run_usage.report_counts(destination).items()},
    }


def publish_legacy(source, inventory_dir, destination, root, snapshot, basename, revision, args):
    """Build a fresh personal-only report from the captured personal scan."""
    legacy_locations(root, inventory_dir, destination)
    root_identity(root, personal=True)
    run_usage.private_directory(inventory_dir)
    with (inventory_dir / ".collection.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        manifest = run_usage.legacy_manifest(root, inventory_dir)
        completed = inventory_dir / f"{basename}.jsonl"
        fd = os.open(completed, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "wb") as target, source.open("rb") as personal:
                shutil.copyfileobj(personal, target, length=1024**2)
                target.flush()
                os.fsync(target.fileno())
            payload = publish_usage_report(
                completed, destination, root, snapshot, revision, args,
            )
        except BaseException:
            completed.unlink(missing_ok=True)
            raise
        run_usage.write_manifest(manifest, payload)
        run_usage.prune_inventories(inventory_dir, completed)


def scan_root(db, root, personal, args, scratch, inventory, scanner, run_id):
    """Roll back just this root when its scan or validation is incomplete."""
    coverage = {"root": str(root), "snapshot_at": None, "status": "unavailable"}
    try:
        before = root_identity(root, personal)
    except (OSError, ValueError):
        return coverage, None
    stamp = datetime.now(UTC)
    coverage["snapshot_at"] = stamp.isoformat()
    source = Path(scratch) / ("personal.jsonl" if personal else "root.jsonl")
    source.touch(mode=0o600)
    offset = inventory.tell()
    db.execute("SAVEPOINT scanned_root")
    counts = None
    try:
        subprocess.run([
            str(scanner), f"--prefix={root}", f"--outfile={source}",
            f"--threads={args.threads}", f"--process={args.processes}", f"--nodes={args.nodes}",
        ], check=True)
        if root_identity(root, personal) != before:
            raise ValueError("root changed while scanning")
        signature = usage.signatures([source])
        _, cutoff = usage.lifecycle_policy(run_id, stamp)
        counts = usage.aggregate(db, [source], str(root), scratch, cutoff,
                                 per_root=True, personal=personal)
        with source.open("rb") as raw:
            raw.seek(-1, os.SEEK_END)
            terminated = raw.read(1) == b"\n"
            raw.seek(0)
            shutil.copyfileobj(raw, inventory, length=1024**2)
            if not terminated:
                inventory.write(b"\n")
        if usage.signatures([source]) != signature:
            raise ValueError("root inventory changed during publication")
        coverage["status"] = "partial" if counts[2] else "complete"
    except Exception as error:  # noqa: BLE001 - isolate DuckDB/SQLite/scan failures to this root
        db.execute("ROLLBACK TO scanned_root")
        inventory.seek(offset)
        inventory.truncate()
        coverage["status"] = "partial" if source.stat().st_size else "unavailable"
        if coverage["status"] == "unavailable":
            coverage["snapshot_at"] = None
        counts = None
        print(f"usage: root {root} is {coverage['status']}: {error}", file=sys.stderr)
    finally:
        db.execute("RELEASE scanned_root")
        if not personal or counts is None:
            source.unlink(missing_ok=True)
    return coverage, counts


def collect(args):
    """Preserve personal usage while sealing independent mapped-root coverage."""
    mapped = additional_roots(args.additional_root)
    if not getattr(args, "stage_records", False):
        raise ValueError("additional roots require --nightly-run-id and --stage-records")
    run_id = str(uuid.UUID(getattr(args, "nightly_run_id", None) or ""))
    job_id = int(os.environ.get("SLURM_JOB_ID", "0"))
    if job_id <= 0:
        raise ValueError("records staging requires a Slurm job ID")
    personal_root = Path(args.root).absolute()
    if str(personal_root) != args.root or personal_root == Path("/") or personal_root in mapped:
        raise ValueError("personal root must be a distinct canonical absolute path")
    inventory_dir = private_location(Path(args.inventory_dir)).resolve()
    output = private_location(Path(args.output))
    temporary_root = private_location(Path(tempfile.gettempdir())).resolve()
    if (not inventory_dir.is_relative_to(temporary_root) or inventory_dir == temporary_root
            or inventory_dir.is_relative_to(personal_root)):
        raise ValueError("mapped inventory must use a private job-local temporary directory")
    legacy = getattr(args, "legacy_inventory_dir", None)
    legacy = private_location(Path(legacy)) if legacy else None
    if legacy is not None:
        legacy_locations(personal_root, legacy, output)
    run_usage.private_directory(inventory_dir)
    if getattr(args, "fss_usage", None) and getattr(args, "fss_carry_forward", False):
        raise ValueError("pass either --fss-usage or --fss-carry-forward")
    fss = (usage.carried_fss_metadata(output) if getattr(args, "fss_carry_forward", False)
           else usage.fss_metadata(getattr(args, "fss_usage", None)))
    project = Path(__file__).resolve().parents[1]
    scanner = Path(args.stat_command or project / "stat_srun").resolve()
    stamp = datetime.now(UTC)
    basename = stamp.strftime("lustre-%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:8]
    completed = inventory_dir / f"{basename}.jsonl"
    pending = inventory_dir / f".{basename}.jsonl"
    manifest = inventory_dir / "latest.json"
    with (inventory_dir / ".collection.lock").open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("another usage collection is already active") from error
        for stale in inventory_dir.glob(".lustre-*.jsonl"):
            if stale.is_file() and not stale.is_symlink():
                stale.unlink()
        try:
            with tempfile.TemporaryDirectory(prefix=".usage-roots-") as scratch:
                report = Path(scratch) / "usage.sqlite3"
                metadata, _ = usage.lifecycle_policy(run_id, stamp)
                coverage = []
                personal_counts = None
                fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as raw, closing(sqlite3.connect(report)) as db:
                    report.chmod(0o600)
                    db.executescript(usage.SCHEMA)
                    usage.create_lifecycle(db, per_root=True)
                    db.execute("CREATE TABLE lifecycle_roots (root_path TEXT PRIMARY KEY, "
                               "snapshot_at TEXT, status TEXT NOT NULL)")
                    for root in [personal_root, *mapped]:
                        personal = root == personal_root
                        item, counts = scan_root(db, root, personal, args, scratch, raw, scanner, run_id)
                        coverage.append(item)
                        db.execute("INSERT INTO lifecycle_roots VALUES (?, ?, ?)",
                                   (item["root"], item["snapshot_at"], item["status"]))
                        if personal:
                            personal_counts = counts
                    metadata.update({
                        "schema_version": "1", "owner_uid": str(os.getuid()),
                        "root": str(personal_root), "status": coverage[0]["status"],
                        "complete_input": "true" if coverage[0]["status"] == "complete" else "false",
                        "snapshot_at": coverage[0]["snapshot_at"] or "",
                        "published_at": datetime.now(UTC).isoformat(),
                        "source": str(completed), **fss,
                    })
                    if personal_counts is not None:
                        metadata.update(zip(("entries", "apparent_bytes", "unreadable_directories"),
                                            map(str, personal_counts)))
                    db.executemany("INSERT INTO metadata VALUES (?, ?)", metadata.items())
                    usage.index_lifecycle(db)
                    db.execute("CREATE INDEX directories_parent ON directories"
                               "(parent_path, apparent_bytes DESC, path)")
                    db.commit()
                    raw.flush()
                    os.fsync(raw.fileno())
                directory = run_usage.RECORDS_ROOT / str(job_id) / "input"
                payload = {
                    "status": "complete", "snapshot_at": stamp.isoformat(),
                    "published_at": metadata["published_at"], "root": str(personal_root),
                    "inventory": str(completed), "report": None,
                    "revision": run_usage.revision(project), "report_bytes": report.stat().st_size,
                    "records_roots": coverage, "records_stage_status": "incomplete",
                    "legacy_report_status": "retained",
                    **{f"report_{key}": value for key, value in run_usage.report_counts(report).items()},
                }
                if pending.stat().st_size:
                    try:
                        run_usage.stage_records(directory, job_id, run_id, report, pending)
                    except (OSError, ValueError) as error:
                        payload["records_stage_status"] = "failed"
                        print(f"usage: nightly records staging failed: {error}", file=sys.stderr)
                    else:
                        payload.update(records_stage_status="staged", report=str(directory / "usage.sqlite3"))
                if personal_counts is not None and legacy is not None:
                    try:
                        publish_legacy(Path(scratch) / "personal.jsonl", legacy, output,
                                       personal_root, coverage[0]["snapshot_at"], basename,
                                       payload["revision"], args)
                    except (OSError, ValueError) as error:
                        payload["legacy_report_status"] = "failed"
                        print(f"usage: personal report retained: {error}", file=sys.stderr)
                    else:
                        payload["legacy_report_status"] = "published"
                os.replace(pending, completed)
                run_usage.write_manifest(manifest, payload)
                run_usage.prune_inventories(inventory_dir, completed)
            return manifest
        finally:
            pending.unlink(missing_ok=True)
