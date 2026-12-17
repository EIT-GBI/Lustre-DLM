"""Publish existing owner usage from an independently attested personal capture."""

import fcntl
import os
import re
import stat
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from . import (
    inventory, owner_roots, publish_inventory, run_usage, uid_inventory, usage,
)


def publish_captured_usage(
            capture, *, nightly_run_id, revision,
            fss_usage=None, fss_carry_forward=False,
        ) -> Path:
    """Return usage-latest.json after publishing the owner's existing SQLite report.

    The protected caller attests that this exact completed capture was taken
    with the recipient's effective UID/GID/groups and authorized root. Descriptor
    fields and local checksums alone establish no capture authority or freshness
    policy. This helper performs no filesystem traversal or identity changes.
    """
    capture = inventory._read(inventory._encode(capture))
    captured_root = uid_inventory.validate_capture(capture)
    uid = os.getuid()
    if (captured_root is None or uid <= 0 or os.geteuid() != uid
            or capture["execution_uid"] != uid):
        raise ValueError("usage capture must be completed under the actual owner UID")
    uid_inventory._uuid(nightly_run_id)
    if not isinstance(revision, str) or not re.fullmatch(r"[a-f0-9]{40}", revision):
        raise ValueError("usage capture needs its pinned source revision")
    snapshot = datetime.fromisoformat(capture["snapshot_at"])
    if snapshot > datetime.now(UTC):
        raise ValueError("usage capture snapshot must not be in the future")
    root = Path(capture["root"])
    if owner_roots.root_identity(root, personal=True) != captured_root:
        raise ValueError("usage capture root identity changed")
    source = Path(capture["inventory"]["path"])
    if source.suffix.lower() != ".jsonl":
        raise ValueError("usage capture must be the completed JSONL inventory")
    before = uid_inventory._identity(uid_inventory._private(source))
    publish_inventory._verify(source, capture["inventory"], uid)

    destination = root / ".gbi" / "usage.sqlite3"
    directory = destination.parent / "inventory"
    for path, private in ((destination.parent, False), (directory, True)):
        path.mkdir(mode=0o700, exist_ok=True)
        publish_inventory._directory(path, private)
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(directory / ".collection.lock", flags, 0o600), "a+") as lock:
        info = os.fstat(lock.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != uid
                or info.st_mode & 0o022 or info.st_nlink != 1):
            raise ValueError("collection lock is not a protected caller-owned file")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run_usage.legacy_manifest(root, directory)
        result = directory / "usage-latest.json"
        publish_inventory._pointer(result)
        usage.check_output(destination)
        if destination.exists():
            previous = run_usage.report_counts(destination).get("snapshot_at")
            if previous is not None and snapshot < datetime.fromisoformat(previous):
                raise ValueError("usage capture is older than the current owner report")

        def before_replace(metadata):
            if uid_inventory._identity(uid_inventory._private(source)) != before:
                raise ValueError("usage capture changed during publication")
            if owner_roots.root_identity(root, personal=True) != captured_root:
                raise ValueError("usage capture root changed during publication")
            if metadata["status"] != capture["status"]:
                raise ValueError("usage capture coverage differs from its completed rows")

        payload = owner_roots.publish_usage_report(
            source, destination, root, capture["snapshot_at"], revision,
            SimpleNamespace(
                nightly_run_id=nightly_run_id, fss_usage=fss_usage,
                fss_carry_forward=fss_carry_forward, strict_root=True,
            ), before_replace=before_replace,
        )
        run_usage.write_manifest(result, payload)
        return result
