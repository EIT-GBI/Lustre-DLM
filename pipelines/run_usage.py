#!/usr/bin/env python3
"""Collect one owner inventory and publish its usage report atomically."""

from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import uuid

if __package__:
    from .inventory import write_pair
else:
    from inventory import write_pair

RECORDS_ROOT = Path("/var/tmp/prefect-records")
MAX_RECORD_BYTES = 50 * 1024**3


def private_directory(path: Path) -> None:
    """Create the inventory directory or verify that only its owner can access it."""
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.stat()
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("inventory directory must be caller-owned and private")


def report_counts(report: Path) -> dict[str, str]:
    """Read the published report's own totals for the completion manifest."""
    keys = ("status", "entries", "apparent_bytes", "unreadable_directories", "snapshot_at",
            "fss_observed_at", "nightly_run_id", "lifecycle_schema_version", "inventory_schema_version")
    with sqlite3.connect(f"{report.as_uri()}?mode=ro", uri=True) as db:
        rows = dict(db.execute(
            f"SELECT key, value FROM metadata WHERE key IN ({','.join('?' * len(keys))})", keys
        ))
    return {key: rows[key] for key in keys if key in rows}


def prune_inventories(inventory_dir: Path, keep: Path) -> None:
    """Prune legacy JSONL; paired snapshots await verified history publication."""
    for path in inventory_dir.glob("lustre-*.jsonl"):
        if (path != keep and path.is_file() and not path.is_symlink()
                and not path.with_suffix(".parquet").exists()):
            path.unlink()


def revision(root: Path) -> str:
    """Use the deployed revision when supplied, otherwise read the checkout's HEAD."""
    configured = os.environ.get("LUSTRE_DLM_REVISION", "").strip()
    if configured:
        return configured
    result = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        capture_output=True, text=True, check=False,
    )
    return result.stdout.strip() if result.returncode == 0 else "unknown"


def write_manifest(manifest: Path, payload: dict) -> None:
    """Replace the completion manifest after the new JSON has reached disk."""
    fd, name = tempfile.mkstemp(prefix=".latest-", suffix=".json", dir=manifest.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as temporary:
            json.dump(payload, temporary, sort_keys=True)
            temporary.write("\n")
            temporary.flush()
            os.fsync(temporary.fileno())
        os.replace(name, manifest)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def legacy_manifest(root: Path, inventory_dir: Path) -> Path:
    """Keep the v3 inventory pointer while returning a separate usage result."""
    if __package__:
        from .publish_inventory import legacy_result_path
    else:
        from publish_inventory import legacy_result_path
    return legacy_result_path(root, inventory_dir)


def stage_records(directory: Path, job_id: int, run_id: str, report: Path, inventory: Path) -> None:
    """Close and checksum both files before leaving the job-local completion marker."""
    uid = os.getuid()
    info = directory.stat(follow_symlinks=False)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != uid or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError("records input directory is not private to the job owner")
    files = {}
    for kind, source, name in (
        ("usage", report, "usage.sqlite3"), ("inventory", inventory, "inventory.jsonl"),
    ):
        with source.open("rb") as source_file:
            original = os.fstat(source_file.fileno())
            length = original.st_size
            if not 0 < length <= MAX_RECORD_BYTES:
                raise ValueError(f"{kind} has an unsupported single-request size")
            checksum = hashlib.sha256()
            copied = 0
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
            with os.fdopen(os.open(directory / name, flags, 0o600), "wb") as staged:
                while chunk := source_file.read(1024**2):
                    copied += len(chunk)
                    if copied > length:
                        raise ValueError(f"{kind} grew while preparing the handoff")
                    staged.write(chunk)
                    checksum.update(chunk)
                staged.flush()
                os.fsync(staged.fileno())
            if copied != length:
                raise ValueError(f"{kind} became short while preparing the handoff")
            current = source.stat()
            if (original.st_dev, original.st_ino, original.st_mtime_ns, original.st_ctime_ns) != (
                current.st_dev, current.st_ino, current.st_mtime_ns, current.st_ctime_ns,
            ):
                raise ValueError(f"{kind} changed while preparing the handoff")
        files[kind] = {"bytes": length, "sha256": base64.b64encode(checksum.digest()).decode("ascii")}
    write_manifest(directory / "complete.json", {
        "schema_version": 1, "job_id": job_id, "run_id": run_id, "uid": uid, "files": files,
    })


def run(args) -> Path:
    """Scan under the owner's lock, publish the report, then advance latest.json."""
    if getattr(args, "root_captures", None):
        if __package__:
            from .uid_inventory import collect
        else:
            from uid_inventory import collect
        return collect(args)
    if getattr(args, "additional_root", None):
        if getattr(args, "parquet", False):
            raise ValueError("--parquet is not yet supported with --additional-root")
        if __package__:
            from .owner_roots import collect
        else:
            from owner_roots import collect
        return collect(args)
    if getattr(args, "legacy_inventory_dir", None):
        raise ValueError("--legacy-inventory-dir requires --additional-root")
    project = Path(__file__).resolve().parents[1]
    owner_root = Path(args.root).resolve(strict=True)
    if not owner_root.is_dir() or owner_root.stat().st_uid != os.getuid():
        raise ValueError("root must be an existing directory owned by the caller")
    inventory_dir = Path(args.inventory_dir).expanduser().resolve()
    private_directory(inventory_dir)
    output = Path(args.output).expanduser().resolve()
    stamp = datetime.now(timezone.utc).replace(microsecond=0)
    snapshot_at = stamp.isoformat().replace("+00:00", "Z")
    basename = stamp.strftime("lustre-%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:8]
    completed = inventory_dir / f"{basename}.jsonl"
    parquet = completed.with_suffix(".parquet")
    manifest = inventory_dir / "latest.json"
    lock_path = inventory_dir / ".collection.lock"
    stat_command = Path(args.stat_command or project / "stat_srun").resolve()
    publisher = Path(args.publisher or project / "pipelines" / "usage.py").resolve()
    nightly_run_id = getattr(args, "nightly_run_id", None)
    records_job_id = None
    if getattr(args, "stage_records", False):
        nightly_run_id = str(uuid.UUID(nightly_run_id or ""))
        records_job_id = int(os.environ.get("SLURM_JOB_ID", "0"))
        if records_job_id <= 0:
            raise ValueError("records staging requires a Slurm job ID")

    with lock_path.open("a+", encoding="utf-8") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("another usage collection is already active") from error
        manifest = legacy_manifest(owner_root, inventory_dir)
        # With the lock held, hidden inventories can only belong to interrupted runs.
        for stale in inventory_dir.glob(".lustre-*.jsonl"):
            if stale.is_file() and not stale.is_symlink():
                stale.unlink()
        fd, pending_name = tempfile.mkstemp(
            prefix=f".{basename}-", suffix=".jsonl", dir=inventory_dir
        )
        os.close(fd)
        pending = Path(pending_name)
        pair_ready = published = False
        try:
            subprocess.run([
                str(stat_command), f"--prefix={owner_root}", f"--outfile={pending}",
                f"--threads={args.threads}", f"--process={args.processes}",
                f"--nodes={args.nodes}",
            ], check=True)
            if getattr(args, "parquet", False):
                entries = write_pair(pending, completed, parquet, str(owner_root))
                pair_ready = True
            else:
                os.replace(pending, completed)
            subprocess.run([
                sys.executable, str(publisher), "--input", str(completed),
                "--root", str(owner_root), "--output", str(output),
                "--completed", "--snapshot-at", snapshot_at,
                *(["--fss-usage", str(Path(args.fss_usage).resolve())]
                  if args.fss_usage else []),
                *(["--fss-carry-forward"] if getattr(args, "fss_carry_forward", False) else []),
                *(["--nightly-run-id", nightly_run_id] if nightly_run_id else []),
            ], check=True, stdout=sys.stderr)
            payload = {
                "status": "complete", "snapshot_at": snapshot_at,
                "published_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "root": str(owner_root), "inventory": str(completed),
                "report": str(output), "revision": revision(project),
                "report_bytes": output.stat().st_size,
                **{f"report_{key}": value for key, value in report_counts(output).items()},
            }
            if pair_ready:
                payload.update(parquet=str(parquet), entries=entries)
            if records_job_id is not None:
                payload["records_stage_status"] = "incomplete"
                if payload.get("report_status") == "complete":
                    try:
                        directory = RECORDS_ROOT / str(records_job_id) / "input"
                        stage_records(directory, records_job_id, nightly_run_id, output, completed)
                    except (OSError, ValueError) as error:
                        print(f"usage: nightly records staging failed: {error}", file=sys.stderr)
                        payload["records_stage_status"] = "failed"
                    else:
                        payload["records_stage_status"] = "staged"
            write_manifest(manifest, payload)
            published = True
            prune_inventories(inventory_dir, completed)
            return manifest
        finally:
            pending.unlink(missing_ok=True)
            if pair_ready and not published:
                completed.unlink(missing_ok=True)
                parquet.unlink(missing_ok=True)


def _terminate(signum, _frame):
    # scancel sends SIGTERM: unwind through the finally blocks so the
    # unfinished inventory is removed and the previous outputs are kept.
    raise SystemExit(128 + signum)


def main() -> int:
    signal.signal(signal.SIGTERM, _terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", help="owner's canonical Lustre root")
    parser.add_argument("--root-captures", help="private pinned root-capture plan; partition without scanning")
    parser.add_argument("--additional-root", action="append", default=[],
                        help="mapped canonical project/shared root; repeat for each root")
    parser.add_argument("--inventory-dir", required=True, help="private completed inventories and manifest")
    parser.add_argument("--legacy-inventory-dir", help="optional personal-only inventory publication for mapped runs")
    parser.add_argument("--output", help="owner-scoped SQLite usage report")
    parser.add_argument("--parquet", action="store_true",
                        help="opt in to matching JSONL/Parquet output; requires coordinated history cleanup")
    parser.add_argument("--nightly-run-id", help="add lifecycle rows for this Prefect run UUID")
    parser.add_argument("--stage-records", action="store_true", help="stage a complete report for the Slurm epilog")
    parser.add_argument("--fss-usage", help="owner-scoped OCI FSS usage JSON")
    parser.add_argument("--fss-carry-forward", action="store_true",
                        help="FSS lookup failed this week: keep the previous FSS values")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--processes", type=int, default=1)
    parser.add_argument("--nodes", type=int, default=1)
    parser.add_argument("--stat-command", help=argparse.SUPPRESS)
    parser.add_argument("--publisher", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not args.root_captures and (not args.root or not args.output):
        parser.error("--root and --output are required without --root-captures")
    if args.fss_usage and args.fss_carry_forward:
        parser.error("pass either --fss-usage or --fss-carry-forward")
    if min(args.threads, args.processes, args.nodes) < 1:
        parser.error("threads, processes and nodes must be positive")
    try:
        print(run(args))
        return 0
    except Exception as error:
        print(f"usage collection failed; previous outputs retained: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
