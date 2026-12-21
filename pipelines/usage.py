#!/usr/bin/env python3
"""Publish a private directory summary from an explicitly completed inventory."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
import errno
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import sqlite3
import stat
import sys
import tempfile
from uuid import UUID


SCHEMA = """
CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE directories (
    path TEXT PRIMARY KEY, parent_path TEXT NOT NULL,
    apparent_bytes INTEGER NOT NULL, entries INTEGER NOT NULL
);
"""

LIFECYCLE_SCHEMA = """
CREATE TABLE IF NOT EXISTS lifecycle_files (
    path TEXT PRIMARY KEY, {root_column}parent_path TEXT NOT NULL, size_bytes INTEGER NOT NULL,
    mode INTEGER NOT NULL, uid INTEGER NOT NULL, gid INTEGER NOT NULL,
    nlink INTEGER NOT NULL, inode INTEGER NOT NULL, atime TEXT NOT NULL,
    mtime TEXT NOT NULL, ctime TEXT NOT NULL, last_used TEXT NOT NULL, skip_reason TEXT
)
"""
LIFECYCLE_COLUMNS = {
    "st_mode": "BIGINT", "st_uid": "BIGINT", "st_gid": "BIGINT", "st_nlink": "BIGINT",
    "st_ino": "UBIGINT", "st_atime_ns": "BIGINT", "st_mtime_ns": "BIGINT", "st_ctime_ns": "BIGINT",
}
NANOSECONDS = 1_000_000_000
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def source_files(source: Path) -> list[Path]:
    """Resolve a single inventory or the Parquet parts in a dataset directory."""
    if source.is_file() and source.suffix.lower() in {".parquet", ".jsonl"}:
        return [source]
    if source.is_dir():
        files = sorted(path for path in source.rglob("*.parquet") if path.is_file())
        if files:
            return files
    raise ValueError("input must be completed JSONL, Parquet, or a Parquet dataset directory")


def signatures(files):
    """Capture file identity, size and modification time to detect input changes."""
    return [(str(path), info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
            for path in files for info in [path.stat()]]


def check_output(destination):
    directory = destination.parent.stat()
    if directory.st_uid != os.getuid() or directory.st_mode & 0o022:
        raise ValueError("output directory must be caller-owned and not writable by others")
    try:
        info = destination.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
        raise ValueError("existing output must be a regular file owned by the caller")


def fss_metadata(path):
    """Validate the caller's FSS measurement and map it to SQLite metadata keys."""
    if not path:
        return {}
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if str(payload.get("owner_uid")) != str(os.getuid()):
        raise ValueError("FSS usage belongs to another user")
    observed = datetime.fromisoformat(str(payload.get("observed_at", "")).replace("Z", "+00:00"))
    if observed.tzinfo is None or observed > datetime.now(timezone.utc):
        raise ValueError("FSS usage time must include a timezone and must not be in the future")
    values = {}
    for source, target in (("used_bytes", "fss_used_bytes"), ("files", "fss_files"),
                           ("limit_bytes", "fss_limit_bytes")):
        # OCI FSS quota accounting reports bytes only; file counts are optional.
        if source not in payload and source in {"files", "limit_bytes"}:
            continue
        value = int(payload[source])
        if value < 0:
            raise ValueError(f"FSS {source} must not be negative")
        values[target] = str(value)
    source = str(payload.get("source", "OCI FSS per-UID usage"))
    if len(source) > 80 or any(ord(character) < 32 for character in source):
        raise ValueError("FSS usage source label is invalid")
    values.update(fss_observed_at=observed.isoformat(), fss_source=source)
    return values


def carried_fss_metadata(destination):
    """Date the failed lookup and retain the owner's last measurement and its date."""
    failed = {"fss_lookup_failed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    if not destination.exists():
        return failed
    try:
        with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as db:
            previous = dict(db.execute("SELECT key, value FROM metadata"))
    except sqlite3.Error:
        return failed
    if previous.get("owner_uid") != str(os.getuid()) or "fss_used_bytes" not in previous:
        return failed
    keep = ("fss_used_bytes", "fss_files", "fss_limit_bytes", "fss_observed_at", "fss_source")
    return {**{key: previous[key] for key in keep if key in previous}, **failed}


def ensure_directory(db, path):
    """Create inferred ancestors without assuming the inventory listed each one."""
    while True:
        parent = "" if path == "." else str(PurePosixPath(path).parent)
        inserted = db.execute("INSERT OR IGNORE INTO directories VALUES (?, ?, 0, 0)", (path, parent))
        if not inserted.rowcount:
            return  # Its ancestors were created when this directory was inserted.
        if path == ".":
            return
        path = parent


def select_inventory(source, root, lifecycle=False):
    """Expose the selected source rows without materializing the full subset."""
    import duckdb

    path = duckdb.ColumnExpression("path")
    selected = source.table("inventory").filter(
        (path == duckdb.ConstantExpression(root))
        | duckdb.FunctionExpression("starts_with", path, duckdb.ConstantExpression(root + "/"))
    )
    columns = ["path", "st_size", "code"]
    if lifecycle:
        columns.extend(LIFECYCLE_COLUMNS)
    selected.project(", ".join(columns)).create_view("selected")


def duckdb_memory_limit():
    """Default to 40% of Slurm memory with a 512 MB floor for DuckDB."""
    configured = os.environ.get("LUSTRE_DLM_DUCKDB_MEMORY", "").strip()
    if configured:
        return configured
    try:
        job_mib = int(os.environ.get("SLURM_MEM_PER_NODE", ""))
    except ValueError:
        return "512MB"
    return f"{max(512, job_mib * 2 // 5)}MB"


def validate_rows(source, *, capture_root=None):
    """Reject invalid rows and return entry, byte and unreadable-directory counts."""
    print("usage: validating completed inventory", file=sys.stderr, flush=True)
    allowed = f"code IN (0, {errno.EACCES})"
    params = {}
    if capture_root is not None:
        # Opening a nested directory can fail with EPERM after a successful stat.
        params["root"] = capture_root
        allowed += f""" OR (
            code = {errno.EPERM} AND path <> $root
            AND st_mode BETWEEN {stat.S_IFDIR} AND {stat.S_IFDIR | 0o7777}
            AND st_uid >= 0 AND st_gid >= 0 AND st_nlink > 0 AND st_ino > 0
            AND st_atime_ns IS NOT NULL AND st_mtime_ns IS NOT NULL
            AND st_ctime_ns IS NOT NULL
        )"""
    count, total, unreadable, invalid = source.execute(f"""
        SELECT count(*), sum(st_size), count(*) FILTER (WHERE code <> 0),
            count(*) FILTER (WHERE ({allowed}) IS NOT TRUE
                OR st_size IS NULL OR st_size < 0
                OR contains(path, '//') OR contains(path, '/./') OR contains(path, '/../')
                OR ends_with(path, '/.') OR ends_with(path, '/..') OR ends_with(path, '/'))
        FROM selected
    """, params).fetchone()
    if invalid:
        raise ValueError(f"selected inventory has {invalid} failed or invalid entries")
    if not count:
        raise ValueError("inventory contains no entries for the selected root")
    return count, int(total), unreadable


def write_parent_totals(db, source, root, scratch):
    """Group entries by parent on scratch disk, then copy folder totals into SQLite."""
    print("usage: finding directory paths", file=sys.stderr, flush=True)
    grouped = str(Path(scratch) / "parents.parquet")
    source.execute("""
        COPY (
            SELECT CASE WHEN path = $root THEN path
                        ELSE regexp_replace(path, '/[^/]*$', '') END AS path,
                   sum(st_size) AS size, count(*) AS entries
            FROM selected GROUP BY 1
        ) TO $output (FORMAT PARQUET)
    """, {"root": root, "output": grouped})
    source.read_parquet(grouped).create_view("parents")
    cursor = source.execute("SELECT path, size, entries FROM parents")
    print("usage: writing directory totals", file=sys.stderr, flush=True)
    while batch := cursor.fetchmany(1000):
        for directory, size, entries in batch:
            relative = PurePosixPath(directory).relative_to(root).as_posix()
            ensure_directory(db, relative)
            db.execute(
                "UPDATE directories SET apparent_bytes=apparent_bytes+?, "
                "entries=entries+? WHERE path=?", (int(size), entries, relative)
            )


def assign_directory_metadata(db, source, root):
    """Move a listed directory's own entry from its parent into its folder total."""
    print("usage: assigning directory metadata", file=sys.stderr, flush=True)
    cursor = source.execute("""
        SELECT entry.path, entry.st_size
        FROM selected entry JOIN parents parent ON entry.path = parent.path
        WHERE entry.path <> ?
    """, [root])
    while batch := cursor.fetchmany(1000):
        for directory, size in batch:
            relative = PurePosixPath(directory).relative_to(root)
            db.execute(
                "UPDATE directories SET apparent_bytes=apparent_bytes+?, "
                "entries=entries+1 WHERE path=?", (int(size), relative.as_posix())
            )
            db.execute(
                "UPDATE directories SET apparent_bytes=apparent_bytes-?, "
                "entries=entries-1 WHERE path=?", (int(size), relative.parent.as_posix())
            )


def roll_up_totals(db):
    """Add each subtree to its parent after its own children have contributed."""
    print("usage: rolling up folder totals", file=sys.stderr, flush=True)
    paths = db.execute(
        "SELECT path, parent_path FROM directories WHERE path <> '.' "
        "ORDER BY length(path) DESC"
    )
    for path, parent in paths:
        size, entries = db.execute(
            "SELECT apparent_bytes, entries FROM directories WHERE path=?", (path,)
        ).fetchone()
        db.execute(
            "UPDATE directories SET apparent_bytes=apparent_bytes+?, entries=entries+? "
            "WHERE path=?", (size, entries, parent)
        )


def utc_timestamp(nanoseconds):
    seconds, fraction = divmod(nanoseconds, NANOSECONDS)
    whole = datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="seconds")
    return f"{whole[:19]}.{fraction:09d}Z"


def create_lifecycle(db, per_root=False):
    db.execute(LIFECYCLE_SCHEMA.format(
        root_column="root_path TEXT NOT NULL, " if per_root else "",
    ))


def index_lifecycle(db):
    """Build indexes after the bounded inserts, once for the combined report."""
    db.execute("CREATE INDEX IF NOT EXISTS lifecycle_files_last_used ON lifecycle_files(last_used)")
    db.execute("CREATE INDEX IF NOT EXISTS lifecycle_files_parent ON lifecycle_files(parent_path)")


def lifecycle_policy(run_id, stamp, unused_days=90, notice_days=30):
    run_id = str(UUID(run_id))
    if not 0 <= notice_days < unused_days:
        raise ValueError("notice days must be nonnegative and shorter than unused days")
    # Include files that could enter the notice window before the report is stale.
    cutoff = stamp.astimezone(timezone.utc) - timedelta(days=unused_days - notice_days - 1)
    return {
        "nightly_run_id": run_id, "lifecycle_schema_version": "1",
        "inventory_schema_version": "2", "unused_days": str(unused_days),
        "notice_days": str(notice_days),
    }, cutoff


def write_lifecycle(db, source, root, cutoff, *, per_root=False, all_uids=False):
    """Copy old regular files, preserving contributor identities for mapped roots."""
    missing = " OR ".join(f"{column} IS NULL" for column in LIFECYCLE_COLUMNS)
    if source.execute(f"SELECT 1 FROM selected WHERE code = 0 AND ({missing}) LIMIT 1").fetchone():
        raise ValueError("inventory is missing lifecycle stat fields")
    since_epoch = cutoff - EPOCH
    cutoff_ns = (since_epoch.days * 86400 + since_epoch.seconds) * NANOSECONDS
    cutoff_ns += since_epoch.microseconds * 1000
    create_lifecycle(db, per_root)
    root_column = "$root AS root_path, " if per_root else ""
    exclusions = r"(^|/)\.gbi|(^|/)\.prefect-dev(/|$)|^containers(/|$)"
    if not all_uids:
        exclusions += r"|^(projects|shared)(/|$)"
    # Preserve the inode's unsigned bits in SQLite's signed INTEGER.
    cursor = source.execute(f"""
        SELECT path, {root_column}regexp_replace(path, '/[^/]*$', '') AS parent, st_size, st_mode,
               st_uid, st_gid, st_nlink,
               CASE WHEN st_ino > 9223372036854775807
                    THEN st_ino::HUGEINT - 18446744073709551616 ELSE st_ino END,
               st_atime_ns, st_mtime_ns, st_ctime_ns,
               greatest(st_atime_ns, st_mtime_ns, st_ctime_ns) AS last_used,
               CASE WHEN st_nlink <> 1 THEN 'multiple_links'
                    WHEN octet_length(encode(path)) + 10 > 1024 THEN 'oversized_key' END
        FROM selected
        WHERE code = 0 AND ($all_uids OR st_uid = $uid) AND (st_mode & $file_type) = $regular
          AND path <> $root AND last_used <= $cutoff
          AND NOT regexp_matches(substr(path, length($root) + 2), $exclusions)
    """, {"root": root, "uid": os.getuid(), "file_type": 0o170000,
          "regular": stat.S_IFREG, "cutoff": cutoff_ns, "all_uids": all_uids,
          "exclusions": exclusions})
    timestamp_start = 9 if per_root else 8
    placeholders = ", ".join("?" for _ in range(14 if per_root else 13))
    while batch := cursor.fetchmany(1000):
        db.executemany(
            f"INSERT INTO lifecycle_files VALUES ({placeholders})",
            ((*row[:timestamp_start], *(utc_timestamp(value) for value in
               row[timestamp_start:timestamp_start + 4]), row[-1]) for row in batch),
        )
    if not per_root:
        index_lifecycle(db)


def aggregate(
            db, files, root, scratch, lifecycle_cutoff=None,
            *, per_root=False, personal=True, strict_root=False,
        ):
    """Build subtree totals in SQLite and reconcile the root with the inventory."""
    try:
        import duckdb
    except ImportError as error:
        raise ValueError("install the optional producer dependency: duckdb") from error
    with duckdb.connect(config={
        "threads": 1, "memory_limit": duckdb_memory_limit(),
        "preserve_insertion_order": False, "temp_directory": str(scratch)
    }) as source:
        names = [str(path) for path in files]
        schema = {"path": "VARCHAR", "st_size": "BIGINT", "code": "BIGINT"}
        stat_fields = lifecycle_cutoff is not None or strict_root
        if stat_fields:
            schema.update(LIFECYCLE_COLUMNS)
        if files[0].suffix.lower() == ".jsonl":
            source.read_json(names, format="newline_delimited", columns=schema).create_view("inventory")
        else:
            source.read_parquet(names).create_view("inventory")
        columns = {row[0] for row in source.execute("DESCRIBE inventory").fetchall()}
        if missing := schema.keys() - columns:
            raise ValueError(f"inventory is missing columns: {', '.join(sorted(missing))}")
        select_inventory(source, root, stat_fields)
        if (per_root or strict_root) and source.execute(
            "SELECT 1 FROM inventory WHERE path IS NULL OR NOT "
            "(path = ? OR starts_with(path, ?)) LIMIT 1", [root, root + "/"],
        ).fetchone():
            raise ValueError("root inventory contains an unrelated path")
        capture_root = root if strict_root and personal and not per_root else None
        count, total, unreadable = validate_rows(source, capture_root=capture_root)
        if per_root or strict_root:
            roots = source.execute("SELECT st_mode FROM selected WHERE path = ?", [root]).fetchmany(2)
            if len(roots) != 1 or roots[0][0] is None or not stat.S_ISDIR(roots[0][0]):
                raise ValueError("inventory does not identify the scanned root directory")
        if personal:
            write_parent_totals(db, source, root, scratch)
            assign_directory_metadata(db, source, root)
        if lifecycle_cutoff is not None:
            write_lifecycle(db, source, root, lifecycle_cutoff, per_root=per_root, all_uids=not personal)
    if not personal:
        return count, total, unreadable
    roll_up_totals(db)
    observed = db.execute(
        "SELECT apparent_bytes, entries FROM directories WHERE path='.'"
    ).fetchone()
    if observed != (total, count):
        raise ValueError("directory totals do not reconcile with the source")
    return count, total, unreadable


def publish(args, *, before_replace=None):
    """Build on scratch disk, then run the caller's final guard before replacement."""
    temporary = None
    destination_temporary = None
    try:
        if not args.completed:
            raise ValueError("use --completed only after the inventory job has finished successfully")
        stamp = datetime.fromisoformat(args.snapshot_at.replace("Z", "+00:00"))
        if stamp.tzinfo is None or stamp > datetime.now(timezone.utc):
            raise ValueError("snapshot time must include a timezone and must not be in the future")
        lifecycle_metadata = {}
        lifecycle_cutoff = None
        if nightly_run_id := getattr(args, "nightly_run_id", None):
            lifecycle_metadata, lifecycle_cutoff = lifecycle_policy(
                nightly_run_id, stamp, args.unused_days, args.notice_days,
            )
        root = Path(os.path.abspath(args.root))
        root.stat()
        if not root.is_dir() or root.stat().st_uid != os.getuid() or root == Path("/"):
            raise ValueError("root must be an existing directory owned by the caller")
        source = Path(os.path.abspath(args.input))
        source.stat()
        destination = Path(args.output or Path.home() / ".gbi" / "usage.sqlite3").expanduser().absolute()
        destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        check_output(destination)
        files = source_files(source)
        if destination.resolve() in files:
            raise ValueError("source and output must differ")
        if getattr(args, "fss_usage", None) and getattr(args, "fss_carry_forward", False):
            raise ValueError("pass either --fss-usage or --fss-carry-forward")
        fss = (carried_fss_metadata(destination) if getattr(args, "fss_carry_forward", False)
               else fss_metadata(getattr(args, "fss_usage", None)))
        before = signatures(files)
        with tempfile.TemporaryDirectory(prefix=".usage-work-") as scratch:
            # Build the report on worker-local scratch; copy it to FSS only
            # after SQLite has closed it, so FSS sees one sequential write.
            fd, temporary = tempfile.mkstemp(prefix=".usage-", suffix=".sqlite3", dir=scratch)
            os.close(fd)
            with closing(sqlite3.connect(temporary)) as db:
                db.executescript(SCHEMA)
                count, total, unreadable = aggregate(
                    db, files, str(root), scratch, lifecycle_cutoff,
                    strict_root=getattr(args, "strict_root", False),
                )
                print("usage: indexing folder report", file=sys.stderr, flush=True)
                db.execute("CREATE INDEX directories_parent ON directories"
                           "(parent_path, apparent_bytes DESC, path)")
                if before != signatures(source_files(source)):
                    raise ValueError("source changed during publication")
                metadata = {
                    "schema_version": "1", "owner_uid": str(os.getuid()), "root": str(root),
                    "status": "partial" if unreadable else "complete",
                    "complete_input": "false" if unreadable else "true",
                    "unreadable_directories": str(unreadable),
                    "snapshot_at": stamp.isoformat(),
                    "published_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "source": str(source), "entries": str(count), "apparent_bytes": str(total),
                }
                metadata.update(fss)
                metadata.update(lifecycle_metadata)
                db.executemany("INSERT INTO metadata VALUES (?, ?)", metadata.items())
                db.commit()
            fd, destination_temporary = tempfile.mkstemp(
                prefix=".usage-", suffix=".sqlite3", dir=destination.parent
            )
            os.close(fd)
            with open(temporary, "rb") as source_report, open(destination_temporary, "wb") as staged_report:
                shutil.copyfileobj(source_report, staged_report, length=1024 * 1024)
                staged_report.flush()
                os.fsync(staged_report.fileno())
            if before != signatures(source_files(source)):
                raise ValueError("source changed during publication")
        if before_replace is not None:
            before_replace(metadata)
        check_output(destination)
        os.replace(destination_temporary, destination)
        destination_temporary = None
        print(destination)
        return 0
    except Exception as error:
        # DuckDB has its own parse/I/O exceptions. Every failed generation must
        # return failure while keeping the last successfully published report.
        print(f"usage: publication failed; previous report retained: {error}", file=sys.stderr)
        return 2
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)
        if destination_temporary is not None:
            Path(destination_temporary).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="completed JSONL, Parquet, or Parquet dataset directory")
    parser.add_argument("--root", required=True, help="your own canonical Lustre directory")
    parser.add_argument("--output", help="private SQLite report (default: ~/.gbi/usage.sqlite3)")
    parser.add_argument("--completed", action="store_true", help="confirm the inventory job finished successfully")
    parser.add_argument("--snapshot-at", required=True, help="original inventory timestamp with timezone, not conversion time")
    parser.add_argument("--nightly-run-id", help="add lifecycle rows for this Prefect run UUID")
    parser.add_argument("--unused-days", type=int, default=90)
    parser.add_argument("--notice-days", type=int, default=30)
    parser.add_argument("--fss-usage", help="owner-scoped OCI FSS usage JSON")
    parser.add_argument("--fss-carry-forward", action="store_true",
                        help="this week's FSS lookup failed: keep the previous report's FSS values")
    return publish(parser.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
