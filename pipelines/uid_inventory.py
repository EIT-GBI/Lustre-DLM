"""Partition verified root captures without scanning or changing credentials.

All inputs and outputs stay private to the calling service. This producer
manifest is not a protected seal or permission to publish another UID's data.
"""

import base64
import hashlib
import os
import re
import shutil
import stat
import tempfile
import uuid
from collections import OrderedDict
from datetime import datetime
from pathlib import Path, PurePosixPath

if __package__:
    from . import inventory, run_usage
else:
    import inventory
    import run_usage


ROOT_FIELDS = (
    "root", "status", "snapshot_at", "scan_run_id", "job_id", "execution_uid",
    "root_identity", "inventory",
)
MAX_OPEN_PARTITIONS = 16


def _number(value, minimum=0, maximum=2**63):
    if type(value) is not int or not minimum <= value < maximum:
        raise ValueError("capture plan contains an invalid integer")
    return value


def _path(value):
    if not isinstance(value, str):
        raise TypeError("capture plan needs canonical absolute paths")
    path = PurePosixPath(value)
    if (not path.is_absolute() or path == PurePosixPath("/")
            or str(path) != value or ".." in path.parts or "\0" in value):
        raise ValueError("capture plan needs canonical absolute paths")
    return path


def _uuid(value):
    if not isinstance(value, str) or str(uuid.UUID(value)) != value:
        raise ValueError("capture plan needs canonical run UUIDs")


def _description(value):
    if not isinstance(value, dict) or value.keys() != {"path", "bytes", "sha256"}:
        raise ValueError("capture needs a pinned path, size and checksum")
    _path(value["path"])
    _number(value["bytes"])
    checksum = base64.b64decode(value["sha256"], validate=True)
    if len(checksum) != 32 or base64.b64encode(checksum).decode() != value["sha256"]:
        raise ValueError("capture needs a canonical SHA256 checksum")


def validate_capture(item):
    """Validate one completed or unavailable root-capture descriptor."""
    if not isinstance(item, dict) or item.keys() != set(ROOT_FIELDS):
        raise ValueError("root capture metadata is incomplete")
    _path(item["root"])
    if item["status"] == "unavailable":
        if any(item[key] is not None for key in ROOT_FIELDS[2:]):
            raise ValueError("unavailable roots must have no invented capture")
        return None
    if item["status"] not in {"complete", "partial"}:
        raise ValueError("unsupported root capture status")
    _uuid(item["scan_run_id"])
    _number(item["job_id"], 1)
    _number(item["execution_uid"], maximum=2**32)
    if datetime.fromisoformat(item["snapshot_at"]).utcoffset() is None:
        raise ValueError("capture snapshot needs an explicit timezone")
    identity = item["root_identity"]
    if not isinstance(identity, dict) or identity.keys() != {"device", "inode"}:
        raise ValueError("capture needs its observed root identity")
    pair = (_number(identity["device"], maximum=2**64),
            _number(identity["inode"], 1, 2**64))
    _description(item["inventory"])
    return pair


def validate_plan(plan):
    """Reject incomplete identity bindings and whole-root duplicates up front."""
    if (not isinstance(plan, dict) or type(plan.get("schema_version")) is not int
            or plan["schema_version"] != 1
            or plan.get("record_type") != "lustre-root-captures"):
        raise ValueError("unsupported private root-capture plan")
    _uuid(plan["nightly_run_id"])
    _number(plan["job_id"], 1)
    if _number(plan["execution_uid"], maximum=2**32) != os.getuid():
        raise ValueError("partition execution UID differs from the caller")
    expected = plan["expected_roots"]
    if not isinstance(expected, list) or not expected:
        raise ValueError("capture plan needs every expected root")
    paths = sorted(_path(value) for value in expected)
    if len(set(paths)) != len(paths) or any(
        parent in child.parents
        for index, parent in enumerate(paths) for child in paths[index + 1:]
    ):
        raise ValueError("duplicate or overlapping source roots")
    roots = plan["roots"]
    if not isinstance(roots, list) or len(roots) != len(paths):
        raise ValueError("captures differ from the expected source roots")
    seen_roots, seen_identities = set(), set()
    for item in roots:
        pair = validate_capture(item)
        if item["root"] not in expected or item["root"] in seen_roots:
            raise ValueError("duplicate or unexpected source-root capture")
        seen_roots.add(item["root"])
        if pair is not None:
            if pair in seen_identities:
                raise ValueError("duplicate source-root filesystem identity")
            seen_identities.add(pair)
    recipients = plan["recipients"]
    if not isinstance(recipients, list) or not recipients:
        raise ValueError("capture plan needs explicit recipient UIDs")
    uids, owners = set(), set()
    for recipient in recipients:
        if not isinstance(recipient, dict) or recipient.keys() != {"uid", "owner", "root"}:
            raise ValueError("recipient identity is incomplete")
        uid, owner = _number(recipient["uid"], 1, 2**32), recipient["owner"]
        if (not isinstance(owner, str) or not re.fullmatch(r"[a-z_][a-z0-9_-]*", owner)
                or uid in uids or owner in owners or recipient["root"] not in expected):
            raise ValueError("recipient is duplicated or outside the root plan")
        uids.add(uid)
        owners.add(owner)


def _private(path, directory=False):
    info = path.stat(follow_symlinks=False)
    correct_type = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)
    if (path.resolve(strict=True) != path or not correct_type
            or info.st_uid != os.getuid() or info.st_mode & 0o077
            or (not directory and info.st_nlink != 1)):
        raise ValueError("capture artifacts must be canonical, caller-owned and private")
    return info


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            info.st_ctime_ns, info.st_uid, info.st_mode, info.st_nlink)


def _checksum(path):
    with path.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").digest()
    return {"path": str(path), "bytes": path.stat().st_size,
            "sha256": base64.b64encode(digest).decode()}


class _Partitions:
    """Keep open files bounded even when a root interleaves many owner UIDs."""

    def __init__(self, directory, recipients):
        self.files = OrderedDict()
        self.paths = {item["uid"]: directory / f"{item['uid']}.jsonl" for item in recipients}
        for path in self.paths.values():
            path.touch(mode=0o600, exist_ok=False)

    def write(self, uid, record):
        target = self.files.pop(uid, None)
        if target is None:
            if len(self.files) == MAX_OPEN_PARTITIONS:
                self.files.popitem(last=False)[1].close()
            target = self.paths[uid].open("ab")
        self.files[uid] = target
        target.write(inventory._encode(record))

    def close(self):
        for target in self.files.values():
            target.close()
        self.files.clear()


def _capture(item, destination, partitions, seen_files):
    """Copy exact source bytes and route only rows with unambiguous attribution."""
    source = Path(item["inventory"]["path"])
    before = _private(source)
    identity = before.st_dev, before.st_ino
    if identity in seen_files:
        raise ValueError("duplicate source capture file")
    seen_files.add(identity)
    digest, size = hashlib.sha256(), 0
    counts = dict.fromkeys(("records", "partitioned", "deferred_uid", "invalid_records", "errors"), 0)
    status = item["status"]
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as raw, destination.open("xb") as preserved:
        destination.chmod(0o600)
        if _identity(os.fstat(raw.fileno())) != _identity(before):
            raise ValueError("root capture changed before partitioning")
        for line in raw:
            size += len(line)
            if size > item["inventory"]["bytes"]:
                raise ValueError("root capture exceeded its pinned size")
            digest.update(line)
            preserved.write(line)
            counts["records"] += 1
            try:
                record = inventory._read(line)
                path = _path(record.get("path"))
                root = PurePosixPath(item["root"])
                if not path.is_relative_to(root) or record.get("source_root", str(root)) != str(root):
                    raise ValueError("record differs from its captured root")
            except (TypeError, ValueError, UnicodeError):
                counts["invalid_records"] += 1
                status = "partial"
                continue
            if type(record.get("code")) is not int or record["code"] != 0:
                counts["errors"] += 1
                status = "partial"
            uid = record.get("st_uid")
            if type(uid) is not int or not 0 <= uid < 2**32:
                counts["invalid_records"] += 1
                status = "partial"
            elif uid not in partitions.paths:
                counts["deferred_uid"] += 1
            else:
                record["source_root"] = str(root)
                partitions.write(uid, record)
                counts["partitioned"] += 1
        preserved.flush()
        os.fsync(preserved.fileno())
        if (_identity(os.fstat(raw.fileno())) != _identity(before)
                or _identity(_private(source)) != _identity(before)):
            raise ValueError("root capture changed during partitioning")
    actual = {"bytes": size, "sha256": base64.b64encode(digest.digest()).decode()}
    if actual != {key: item["inventory"][key] for key in actual}:
        raise ValueError("root capture size or checksum differs from its pin")
    binding = item | {"inventory": actual}
    return item | {
        "capture_id": hashlib.sha256(inventory._encode(binding)).hexdigest(),
        "declared_status": item["status"], "status": status,
        "source_inventory": item["inventory"],
        "inventory": {"path": str(destination), **actual}, "counts": counts,
    }


def write_uid_pairs(plan, directory):
    """Create one private, checksummed batch from already verified captures.

    The caller owns authorization, capture completeness and durable retention.
    Only a new private staging directory is created; no current user manifest,
    input capture, SQLite report or previous pair is replaced or removed.
    """
    validate_plan(plan)
    directory = Path(directory).absolute()
    _private(directory.parent, directory=True)
    directory.mkdir(mode=0o700)
    try:
        captures = directory / "captures"
        captures.mkdir(mode=0o700)
        with tempfile.TemporaryDirectory(prefix=".uid-partitions-") as scratch:
            partitions = _Partitions(Path(scratch), plan["recipients"])
            roots, seen_files = [], set()
            try:
                for index, item in enumerate(plan["roots"]):
                    roots.append(item if item["inventory"] is None else _capture(
                        item, captures / f"{index:06}.jsonl", partitions, seen_files
                    ))
            finally:
                partitions.close()
            pairs = []
            for recipient in plan["recipients"]:
                owner_dir = directory / str(recipient["uid"])
                owner_dir.mkdir(mode=0o700)
                jsonl, parquet = owner_dir / "inventory.jsonl", owner_dir / "inventory.parquet"
                count = inventory.write_pair(partitions.paths[recipient["uid"]], jsonl, parquet)
                pairs.append(recipient | {"entries": count, "inventory": _checksum(jsonl),
                                          "parquet": _checksum(parquet)})
        manifest = directory / "complete.json"
        run_usage.write_manifest(manifest, {
            "schema_version": 1, "record_type": "lustre-uid-inventory",
            "inventory_schema_version": 3, "status": "complete",
            **{key: plan[key] for key in ("nightly_run_id", "job_id", "execution_uid", "expected_roots")},
            "coverage_status": "complete" if all(root["status"] == "complete" for root in roots) else "partial",
            "roots": roots, "recipients": pairs,
        })
        return manifest
    except BaseException:
        shutil.rmtree(directory)
        raise


def collect(args):
    """The explicit run_usage no-scan entry point; never a source of authority."""
    if not getattr(args, "parquet", False):
        raise ValueError("--root-captures requires explicit --parquet")
    if any(getattr(args, key, None) for key in (
        "root", "output", "additional_root", "legacy_inventory_dir", "stage_records",
        "nightly_run_id", "fss_usage", "fss_carry_forward", "stat_command", "publisher",
    )):
        raise ValueError("--root-captures cannot be combined with scan/publication options")
    source = Path(args.root_captures).absolute()
    _private(source)
    plan = inventory._read(source.read_bytes())
    return write_uid_pairs(plan, args.inventory_dir)
