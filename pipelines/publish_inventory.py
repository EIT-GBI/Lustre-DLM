"""Publish owner inventory pairs and explicitly retire verified prior pairs."""

import argparse
import base64
import fcntl
import hashlib
import json
import os
import re
import stat
import tempfile
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta
from pathlib import Path

if __package__:
    from . import inventory, run_usage, uid_inventory
else:
    import inventory
    import run_usage
    import uid_inventory


MAX_RECEIPT_BYTES = 64 * 1024
MAX_MANIFEST_BYTES = 512 * 1024
CHUNK_BYTES = 1024**2
MANIFEST_FIELDS = (
    "schema_version", "inventory_schema_version", "owner", "uid",
    "nightly_run_id", "job_id", "execution_uid", "root", "snapshot_at",
    "status", "coverage_status", "entries", "roots",
)


def _sha256(body):
    return base64.b64encode(hashlib.sha256(body).digest()).decode("ascii")


def _stamp(value):
    if not isinstance(value, str):
        raise ValueError("inventory snapshot must use UTC")  # noqa: TRY004 - invalid stored metadata
    result = datetime.fromisoformat(value)
    if result.utcoffset() != timedelta(0):
        raise ValueError("inventory snapshot must use UTC")
    return result


@contextmanager
def _file(path):
    before = uid_inventory._private(path)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as source:
        if uid_inventory._identity(os.fstat(source.fileno())) != uid_inventory._identity(before):
            raise ValueError("inventory input changed while opening")
        yield source
        if any(uid_inventory._identity(info) != uid_inventory._identity(before) for info in (
            os.fstat(source.fileno()), path.stat(follow_symlinks=False),
        )):
            raise ValueError("inventory input changed while reading")


def _read(path, maximum):
    with _file(path) as source:
        raw = source.read(maximum + 1)
    if len(raw) > maximum:
        raise ValueError("inventory metadata exceeds its supported size")
    return raw


def _pointer(path):
    try:
        path.stat(follow_symlinks=False)
    except FileNotFoundError:
        return None
    return _read(path, MAX_MANIFEST_BYTES)


def _directory(path, private=False):
    info = path.stat(follow_symlinks=False)
    if (path.resolve(strict=True) != path or not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & (0o077 if private else 0o022)):
        raise ValueError("publication directory must be canonical, caller-owned and protected")


def _sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextmanager
def _collection_lock(directory):
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(directory / ".collection.lock", flags, 0o600), "a+") as lock:
        info = os.fstat(lock.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o022 or info.st_nlink != 1):
            raise ValueError("collection lock is not a protected caller-owned file")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def _pair_paths(directory, manifest):
    basename = ("lustre-" + _stamp(manifest["snapshot_at"]).strftime("%Y%m%dT%H%M%SZ-")
                + manifest["nightly_run_id"])
    return {"inventory": directory / (basename + ".jsonl"),
            "parquet": directory / (basename + ".parquet")}


def _manifest(value, root):
    if not isinstance(value, dict) or not set(MANIFEST_FIELDS) <= value.keys():
        raise ValueError("inventory manifest is missing required metadata")
    manifest = {key: value[key] for key in MANIFEST_FIELDS}
    uid_inventory._uuid(manifest["nightly_run_id"])
    if (type(manifest["uid"]) is not int or manifest["uid"] != os.getuid()
            or os.geteuid() != os.getuid() or manifest["uid"] <= 0):
        raise ValueError("inventory recipient differs from the actual caller UID")
    if (manifest["root"] != str(root)
            or type(manifest["schema_version"]) is not int or manifest["schema_version"] != 3
            or type(manifest["inventory_schema_version"]) is not int
            or manifest["inventory_schema_version"] != 3
            or manifest["status"] != "complete"
            or manifest["coverage_status"] not in ("complete", "partial")
            or not isinstance(manifest["owner"], str) or not manifest["owner"]):
        raise ValueError("history receipt is not a completed inventory for this root")
    uid_inventory._number(manifest["entries"])
    uid_inventory._number(manifest["job_id"], minimum=1)
    uid_inventory._number(manifest["execution_uid"], minimum=1)
    _stamp(manifest["snapshot_at"])
    if not isinstance(manifest["roots"], list) or any(
        not isinstance(item, dict) or not isinstance(item.get("root"), str)
        for item in manifest["roots"]
    ):
        raise ValueError("inventory manifest has invalid root coverage")
    manifest["roots"] = sorted(manifest["roots"], key=lambda item: item["root"])
    commitment = hashlib.sha256(inventory._encode(manifest)[:-1]).hexdigest()
    if value.get("inventory_manifest_sha256") != commitment:
        raise ValueError("history receipt manifest commitment differs")
    return manifest


def _receipt(path, reference, root):
    raw = _read(path, MAX_RECEIPT_BYTES)
    if (not isinstance(reference, dict)
            or reference.keys() != {"key", "bytes", "sha256"}
            or type(reference["bytes"]) is not int
            or reference["bytes"] != len(raw) or reference["sha256"] != _sha256(raw)):
        raise ValueError("history receipt differs from its verified reference")
    receipt = inventory._read(raw)
    manifest = _manifest(receipt, root)
    prefix = f"inventory/{manifest['uid']}/{manifest['nightly_run_id']}"
    if reference["key"] != f"{prefix}/receipt.json":
        raise ValueError("history receipt key differs from its UID and run")
    for kind, suffix in (("inventory", "jsonl"), ("parquet", "parquet")):
        item = receipt[kind]
        if item["key"] != f"{prefix}/inventory.{suffix}":
            raise ValueError("inventory object key differs from its UID and run")
        uid_inventory._description({
            "path": str(root), "bytes": item["bytes"], "sha256": item["sha256"],
        })
        if not (0 if kind == "inventory" else 1) <= item["bytes"] <= run_usage.MAX_RECORD_BYTES:
            raise ValueError("inventory artifact exceeds its supported size")
    return receipt, manifest


def legacy_result_path(root, directory):
    """Select a usage result under the caller's held collection lock.

    Preserve a valid v3 pointer without reading the large immutable pair again.
    This metadata check permits only retention, not new history attestation or
    cleanup. Ordinary usage callers retain their existing completion payload.
    """
    latest = directory / "latest.json"
    raw = _pointer(latest)
    if raw is None:
        return latest
    value = inventory._read(raw)
    if "schema_version" not in value:
        return latest
    manifest = _manifest(value, root)
    _directory(root)
    _directory(directory, private=True)
    if directory != root / ".gbi" / "inventory":
        raise ValueError("current v3 inventory is outside its owner-local directory")
    reference = value.get("receipt")
    if (not isinstance(reference, dict) or reference.keys() != {"key", "bytes", "sha256"}
            or reference["key"] != f"inventory/{manifest['uid']}/{manifest['nightly_run_id']}/receipt.json"):
        raise ValueError("current v3 inventory lacks its exact history receipt reference")
    uid_inventory._description({
        "path": str(root), "bytes": reference["bytes"], "sha256": reference["sha256"],
    })
    if not 0 < reference["bytes"] <= MAX_RECEIPT_BYTES:
        raise ValueError("current v3 history receipt exceeds its supported size")
    for kind, path in _pair_paths(directory, manifest).items():
        if value.get(kind) != str(path):
            raise ValueError("current v3 inventory pair is outside its dated run scope")
        with _file(path) as source:
            if not (0 if kind == "inventory" else 1) <= os.fstat(source.fileno()).st_size <= run_usage.MAX_RECORD_BYTES:
                raise ValueError("current v3 inventory artifact exceeds its supported size")
    return directory / "usage-latest.json"


def _verify(source_path, description, uid, entries=None, output=None):
    """Hash while copying; inspect JSONL ownership in that same bounded pass."""
    digest, size, count = hashlib.sha256(), 0, 0
    destination = nullcontext(None) if output is None else os.fdopen(
        os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
    )
    with destination as target, _file(source_path) as source:
        if os.fstat(source.fileno()).st_size != description["bytes"]:
            raise ValueError("inventory file size differs from verified history")
        read = source.read if entries is None else source.readline
        while chunk := read(CHUNK_BYTES + (entries is not None)):
            if entries is not None:
                if len(chunk) > CHUNK_BYTES:
                    raise ValueError("inventory row exceeds the bounded publication reader")
                row = inventory._read(chunk)
                if type(row.get("st_uid")) is not int or row["st_uid"] != uid:
                    raise ValueError("inventory row belongs to another UID")
                count += 1
            digest.update(chunk)
            size += len(chunk)
            if size > description["bytes"]:
                raise ValueError("inventory grew during publication")
            if target is not None:
                target.write(chunk)
        if (size != description["bytes"]
                or base64.b64encode(digest.digest()).decode("ascii") != description["sha256"]
                or (entries is not None and count != entries)):
            raise ValueError("inventory bytes or row count differ from verified history")
        if target is not None:
            target.flush()
            os.fsync(target.fileno())


def _legacy(previous, root, directory):
    """Recognize the ordinary run_usage pointer, which predates a UID field.

    Its exact bytes are already pinned under the collection lock. The root,
    pointer, directory and adjacent inventory must all belong to this caller;
    legacy rows themselves are retained, never promoted into the new pair.
    """
    required = {
        "status", "snapshot_at", "published_at", "root", "inventory", "report",
        "revision", "report_bytes", "report_status", "report_entries",
        "report_apparent_bytes", "report_unreadable_directories", "report_snapshot_at",
    }
    optional = {
        "report_fss_observed_at", "report_nightly_run_id", "report_lifecycle_schema_version",
        "report_inventory_schema_version", "records_stage_status", "parquet", "entries",
    }
    if (not required <= previous.keys() or previous.keys() - required - optional
            or previous["root"] != str(root) or previous["status"] != "complete"
            or previous["report_status"] not in {"complete", "partial"}
            or not isinstance(previous["revision"], str)
            or not re.fullmatch(r"[0-9a-f]{40}", previous["revision"])
            or type(previous["report_bytes"]) is not int or previous["report_bytes"] <= 0):
        raise ValueError("existing legacy or foreign manifest must remain unchanged")
    snapshot = _stamp(previous["snapshot_at"])
    if (_stamp(previous["report_snapshot_at"]) != snapshot
            or _stamp(previous["published_at"]) < snapshot):
        raise ValueError("legacy report timestamps differ from its snapshot")
    if "report_fss_observed_at" in previous:
        _stamp(previous["report_fss_observed_at"])
    for key in ("report_entries", "report_apparent_bytes", "report_unreadable_directories"):
        if not isinstance(previous[key], str) or not re.fullmatch(r"0|[1-9][0-9]*", previous[key]):
            raise ValueError("legacy report counts must be nonnegative integers")
    if (previous["report_status"] == "complete") != (previous["report_unreadable_directories"] == "0"):
        raise ValueError("legacy report status differs from its unreadable directories")
    if "report_nightly_run_id" in previous:
        uid_inventory._uuid(previous["report_nightly_run_id"])
        if (previous.get("report_lifecycle_schema_version") != "1"
                or previous.get("report_inventory_schema_version") != "2"):
            raise ValueError("legacy lifecycle versions differ from the normal writer")
    elif {"report_lifecycle_schema_version", "report_inventory_schema_version"} & previous.keys():
        raise ValueError("legacy lifecycle versions lack their run identity")
    if "records_stage_status" in previous and (
        "report_nightly_run_id" not in previous
        or previous["records_stage_status"] not in {"incomplete", "failed", "staged"}
    ):
        raise ValueError("legacy records staging status is invalid")
    uid_inventory._path(previous["report"])
    source = Path(uid_inventory._path(previous["inventory"]))
    prefix = snapshot.strftime("lustre-%Y%m%dT%H%M%SZ-")
    if source.parent != directory or not re.fullmatch(prefix + r"[0-9a-f]{8}\.jsonl", source.name):
        raise ValueError("legacy inventory is outside its dated owner-local scope")
    with _file(source) as opened:
        if os.fstat(opened.fileno()).st_size <= 0:
            raise ValueError("legacy inventory is empty")
    if {"parquet", "entries"} & previous.keys():
        if previous.get("parquet") != str(source.with_suffix(".parquet")):
            raise ValueError("legacy Parquet is not paired with its inventory")
        uid_inventory._number(previous.get("entries"))
        with _file(source.with_suffix(".parquet")):
            pass


def publish_latest(
            root, receipt_path, receipt_reference, jsonl, parquet,
            *, previous_sha256=None
        ):
    """Publish a pinned history pair as the calling owner, without retiring data.

    The caller supplies the exact receipt reference from the trusted writer's
    verified Object Storage result. A locally supplied checksum is not proof
    of that verification. Sources are private files readable as this UID.
    ``previous_sha256`` is the hex digest of the observed latest.json, or None
    for an absent pointer. Exact retries also accept the already committed pair.
    """
    root, receipt_path, jsonl, parquet = [
        Path(uid_inventory._path(str(value)))
        for value in (root, receipt_path, jsonl, parquet)
    ]
    _directory(root)
    receipt, manifest = _receipt(receipt_path, receipt_reference, root)
    if previous_sha256 is not None and (
        not isinstance(previous_sha256, str) or len(previous_sha256) != 64
        or set(previous_sha256) - set("0123456789abcdef")
    ):
        raise ValueError("previous manifest digest must be canonical SHA256")
    parent, directory = root / ".gbi", root / ".gbi" / "inventory"
    for path, private in ((parent, False), (directory, True)):
        try:
            path.mkdir(mode=0o700)
        except FileExistsError:
            created = False
        else:
            created = True
        _directory(path, private)
        if created:
            _sync_directory(path.parent)
    latest = directory / "latest.json"
    files = _pair_paths(directory, manifest)
    manifest.update({key: str(path) for key, path in files.items()})
    manifest.update(receipt=dict(receipt_reference),
                    inventory_manifest_sha256=receipt["inventory_manifest_sha256"])
    expected = (json.dumps(manifest, sort_keys=True) + "\n").encode("utf-8")
    if len(expected) > MAX_MANIFEST_BYTES:
        raise ValueError("local inventory manifest exceeds its supported size")
    with _collection_lock(directory):
        before = _pointer(latest)
        committed = before == expected
        if not committed:
            observed = hashlib.sha256(before).hexdigest() if before is not None else None
            if observed != previous_sha256:
                raise ValueError("latest inventory changed since the caller observed it")
            if before is not None:
                previous = inventory._read(before)
                if previous.get("schema_version") == 3:
                    if previous.get("uid") != manifest["uid"] or previous.get("root") != str(root):
                        raise ValueError("existing legacy or foreign manifest must remain unchanged")
                    if previous["nightly_run_id"] == manifest["nightly_run_id"]:
                        raise ValueError("inventory publication would rebind or roll back a snapshot")
                else:
                    _legacy(previous, root, directory)
                if _stamp(previous["snapshot_at"]) > _stamp(manifest["snapshot_at"]):
                    raise ValueError("inventory publication would rebind or roll back a snapshot")
        with tempfile.TemporaryDirectory(prefix=".publish-", dir=directory) as temporary:
            staged = {}
            for kind, source in (("inventory", jsonl), ("parquet", parquet)):
                target = files[kind]
                entries = manifest["entries"] if kind == "inventory" else None
                if target.exists() or target.is_symlink():
                    _verify(target, receipt[kind], manifest["uid"], entries)
                elif committed:
                    raise ValueError("current inventory pair is missing a published file")
                else:
                    pending = Path(temporary) / target.name
                    _verify(source, receipt[kind], manifest["uid"], entries, pending)
                    staged[target] = pending
            # Both closed files have been verified before either becomes current.
            for target, pending in staged.items():
                if target.exists() or target.is_symlink():
                    raise ValueError("completed inventory target appeared during publication")
                os.rename(pending, target)
            _sync_directory(directory)
            if not committed:
                current = _pointer(latest)
                if current != before:
                    raise ValueError("latest inventory changed during publication")
                run_usage.write_manifest(latest, manifest)
                _sync_directory(directory)
    return latest


def retire_verified(root, receipt_path, receipt_reference, *, current_sha256):
    """Retire one prior v3 pair proved by the trusted history caller.

    The receipt reference must come from independent Object Storage
    verification, as for publish_latest; a self-computed local digest is not
    proof. Reader coordination belongs to the caller. No publication path or
    CLI invokes this opt-in helper automatically.
    """
    root, receipt_path = [
        Path(uid_inventory._path(str(value))) for value in (root, receipt_path)
    ]
    directory = root / ".gbi" / "inventory"
    for path, private in ((root, False), (root / ".gbi", False), (directory, True)):
        _directory(path, private)
    receipt, prior = _receipt(receipt_path, receipt_reference, root)
    if (not isinstance(current_sha256, str)
            or not re.fullmatch(r"[0-9a-f]{64}", current_sha256)):
        raise ValueError("current manifest digest must be canonical SHA256")
    latest = directory / "latest.json"
    with _collection_lock(directory):
        before = _pointer(latest)
        if before is None or hashlib.sha256(before).hexdigest() != current_sha256:
            raise ValueError("latest inventory changed since the caller observed it")
        current = _manifest(inventory._read(before), root)
        if (prior["nightly_run_id"] == current["nightly_run_id"]
                or _stamp(prior["snapshot_at"]) >= _stamp(current["snapshot_at"])):
            raise ValueError("retirement requires a strictly older non-current snapshot")
        if legacy_result_path(root, directory) != directory / "usage-latest.json":
            raise ValueError("retirement requires a current v3 inventory pair")
        current_files = {
            path: uid_inventory._identity(uid_inventory._private(path))
            for path in _pair_paths(directory, current).values()
        }
        verified, absent = {}, []
        for kind, path in _pair_paths(directory, prior).items():
            try:
                path.stat(follow_symlinks=False)
            except FileNotFoundError:
                absent.append(str(path))
                continue
            identity = uid_inventory._identity(uid_inventory._private(path))
            _verify(path, receipt[kind], prior["uid"], prior["entries"] if kind == "inventory" else None)
            verified[path] = identity

        def unchanged():
            if _pointer(latest) != before:
                raise ValueError("latest inventory changed during retirement")
            for path, identity in (current_files | verified).items():
                if uid_inventory._identity(uid_inventory._private(path)) != identity:
                    raise ValueError("inventory changed before retirement")

        unchanged()  # Verify every surviving candidate before removing either.
        removed = []
        try:
            for path in tuple(verified):
                unchanged()
                path.unlink()
                removed.append(str(path))
                del verified[path]
        finally:
            _sync_directory(directory)  # Also persist an already-absent retry.
        return {"removed": removed, "absent": absent}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "receipt", "receipt-reference", "inventory", "parquet"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--previous-sha256")
    args = parser.parse_args()
    reference = inventory._read(_read(Path(args.receipt_reference), MAX_RECEIPT_BYTES))
    publish_latest(
        args.root, args.receipt, reference, args.inventory, args.parquet,
        previous_sha256=args.previous_sha256,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
