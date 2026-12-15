#!/usr/bin/env python
"""Walk a live directory tree using one qpipe task per directory."""

from __future__ import annotations

import errno, os, sys, argparse

from collections.abc import Iterable, Iterator
from itertools       import batched
from pathlib         import Path
from typing          import Any

from qpipe import QpipeError
from qpipe.work import (
    Coordinator, Discover, Discovery, Emit, Job, Permanent, Pipeline, Pipes,
    Spec, Worker, run
)


# Maximum child paths sent in one discovery message.
DISCOVER_EVERY = 1_000_000

FIELDS = (
    "st_size", "st_atime", "st_mtime", "st_ctime",
    "st_mode", "st_uid", "st_gid", "st_nlink", "st_ino",
    "st_atime_ns", "st_mtime_ns", "st_ctime_ns",
)


def object_record(name: str, path: str, code: int, obj: Any = None) -> dict[str, Any]:
    """Build an inventory row, omitting stat fields when a lookup failed."""
    record: dict[str, Any] = {
        "name": name,
        "path": path,
        "code": code
    }

    for attr in FIELDS:
        value = getattr(obj, attr, None)
        if value is not None:
            record[attr] = value

    return record


def subdirs(it, result: Emit) -> Iterator[str]:
    """
    Yield child directories for later tasks and emit metadata for other entries.
    """
    for entry in it:
        try:
            if entry.is_dir(follow_symlinks=False):
                yield entry.path
                continue
            result(object_record(
                entry.name, entry.path, 0, entry.stat(follow_symlinks=False)
            ))
        except QpipeError:
            raise  # A broken result pipe ends the worker.
        except FileNotFoundError:
            continue  # The entry disappeared after the listing.
        except OSError:
            result(object_record(entry.name, entry.path, 1))


def scan(spec: Spec, result: Emit, discover: Discover) -> None:
    """
    Send entry rows to result and batches of child paths to discover.

    If listing is denied, the directory's own row carries EACCES.
    """
    path = spec.get("path", ".")
    try:
        entries = os.scandir(path)
    except FileNotFoundError:
        return
    except PermissionError:
        code = errno.EACCES
    except OSError as err:
        raise Permanent(f"cannot list '{path}': {err}") from err
    else:
        code = 0
        with entries:
            for chunk in batched(subdirs(entries, result), DISCOVER_EVERY):
                discover({"children": list(chunk)})

    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return
    result(object_record(os.path.basename(path), path, code, info))


def make_coordinator(args: argparse.Namespace) -> Coordinator:
    """
    Start at the prefix and deduplicate child paths within each parent task.
    """
    seed_prefix = args.prefix

    def spec(prefix: str, depth: int) -> Spec:
        return {"path": prefix, "depth": depth}

    def seeds() -> Iterator[Spec]:
        yield spec(seed_prefix, 0)

    def expand(parent: Spec, disc: Discovery) -> Iterable[Spec]:
        return (
            spec(child, parent["depth"] + 1) for child in disc.get("children", [])
        )

    return Coordinator(
        seeds=seeds, expand=expand, key_of=lambda s: s["path"], dedup="parent"
    )


def make_worker(args: argparse.Namespace) -> Worker:
    """Route each qpipe job to a single directory scan."""
    def process(
            _state: None, job: Job, result: Emit, discover: Discover
        ) -> None:
        scan(job.spec, result, discover)

    return Worker(setup=lambda: None, process=process)


def add_coordinator_args(p: argparse.ArgumentParser) -> None:
    """
    Accept the launcher's --prefix value as the coordinator's positional root.
    """
    p.add_argument("prefix", help="directory where the scan starts")


PIPELINE = Pipeline(
    name="stat",
    describe="Stat an entire directory tree",
    default_pipes=Pipes(
        work="127.0.0.1:9101",
        completions="127.0.0.1:9102",
        results="127.0.0.1:9103",
        wait=30.0
    ),
    make_coordinator=make_coordinator,
    make_worker=make_worker,
    add_coordinator_args=add_coordinator_args
)


if __name__ == "__main__":
    sys.exit(run(PIPELINE))
