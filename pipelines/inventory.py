"""Write equivalent completed JSONL and age-sorted Parquet inventories."""

import hashlib
import json
import math
import os
import shutil
import tempfile
from pathlib import Path

if __package__:
    from .usage import duckdb_memory_limit, signatures
else:
    from usage import duckdb_memory_limit, signatures


NANOSECONDS = ("st_atime_ns", "st_mtime_ns", "st_ctime_ns")
COLUMNS = {
    "name": "VARCHAR", "path": "VARCHAR", "code": "BIGINT",
    "st_size": "BIGINT", "st_atime": "DOUBLE", "st_mtime": "DOUBLE",
    "st_ctime": "DOUBLE", "st_mode": "BIGINT", "st_uid": "BIGINT",
    "st_gid": "BIGINT", "st_nlink": "BIGINT", "st_ino": "UBIGINT",
    **dict.fromkeys(NANOSECONDS, "BIGINT"),
    "source_root": "VARCHAR", "last_used": "BIGINT",
}
ROW_GROUP_SIZE = 122_880


def _fits(value, kind):
    if value is None or kind == "JSON":
        return True
    if kind == "VARCHAR":
        return isinstance(value, str)
    if kind == "DOUBLE":
        return type(value) is float and math.isfinite(value)
    if kind == "UBIGINT":
        return type(value) is int and 0 <= value < 2**64
    return type(value) is int and -(2**63) <= value < 2**63


def _no_constants(value):
    raise ValueError(f"non-JSON numeric constant: {value}")


def _object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("inventory record contains duplicate field names")
    return result


def _read(line):
    record = json.loads(
        line, parse_constant=_no_constants, object_pairs_hook=_object
    )
    if not isinstance(record, dict):
        raise TypeError("inventory record must be a JSON object")
    return record


def _encode(record):
    return json.dumps(
        record, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("ascii") + b"\n"


def _fingerprint(total, encoded):
    # Sum row digests modulo 2^256: order independent, duplicates counted.
    digest = hashlib.sha256(encoded).digest()
    return (total + int.from_bytes(digest)) % 2**256


def write_pair(source, inventory, parquet, source_root=None):
    """Enrich completed raw rows, preserving values and every record.

    No UID, file-type, path or age filtering occurs here. Invalid stat values
    stay in JSON logical columns rather than being coerced to null or floats.
    Missing fields become explicit nulls in both files. Attribution and root
    coverage belong to collection; this conversion never invents an owner.
    """
    import duckdb

    source, inventory, parquet = map(Path, (source, inventory, parquet))
    created = []
    schema = dict(COLUMNS)
    before = signatures([source])
    try:
        with tempfile.TemporaryDirectory(prefix=".inventory-work-") as work:
            scratch = Path(work)
            enriched = scratch / "enriched.jsonl"
            count = 0
            with source.open("rb") as raw, enriched.open("wb") as pending:
                for line in raw:
                    record = _read(line)
                    times = [record.get(field) for field in NANOSECONDS]
                    last_used = max(times) if all(
                        value is not None and _fits(value, "BIGINT")
                        for value in times
                    ) else None
                    if "last_used" in record and (
                        type(record["last_used"]) is not type(last_used)
                        or record["last_used"] != last_used
                    ):
                        raise ValueError("inventory last_used disagrees with stat timestamps")
                    record["last_used"] = last_used
                    if source_root is not None:
                        if record.get("source_root", source_root) != source_root:
                            raise ValueError("inventory source_root differs from the scan")
                        record["source_root"] = source_root
                    if not isinstance(record.get("source_root"), str):
                        raise TypeError("inventory needs its source scan root")
                    for field, value in record.items():
                        kind = schema.setdefault(field, "JSON")
                        if not _fits(value, kind):
                            schema[field] = "JSON"
                    pending.write(_encode(record))
                    count += 1
            if signatures([source]) != before:
                raise ValueError("raw inventory changed during conversion")

            fd = os.open(inventory, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            created.append(inventory)
            expected = 0
            with os.fdopen(fd, "wb") as target, enriched.open("rb") as rows:
                for line in rows:
                    record = dict.fromkeys(schema) | _read(line)
                    encoded = _encode(record)
                    target.write(encoded)
                    expected = _fingerprint(expected, encoded)
                target.flush()
                os.fsync(target.fileno())

            local_parquet = scratch / "inventory.parquet"
            with duckdb.connect(config={
                "threads": 1, "memory_limit": duckdb_memory_limit(),
                "preserve_insertion_order": False,
                "temp_directory": str(scratch / "spill"),
            }) as db:
                db.read_json(
                    str(inventory), format="newline_delimited", columns=schema
                ).create_view("inventory")
                db.execute(f"""
                    COPY (SELECT * FROM inventory
                          ORDER BY last_used ASC NULLS LAST, path ASC)
                    TO ? (FORMAT PARQUET, COMPRESSION ZSTD,
                          ROW_GROUP_SIZE {ROW_GROUP_SIZE})
                """, [str(local_parquet)])
                cursor = db.read_parquet(str(local_parquet)).execute()
                names = cursor.columns
                json_fields = [index for index, name in enumerate(names)
                               if schema[name] == "JSON"]
                actual_count = actual = 0
                while batch := cursor.fetchmany(1000):
                    for values in batch:
                        values = list(values)
                        for index in json_fields:
                            if values[index] is not None:
                                values[index] = json.loads(values[index])
                        encoded = _encode(dict(zip(names, values)))
                        actual = _fingerprint(actual, encoded)
                        actual_count += 1
                if (actual_count, actual) != (count, expected):
                    raise ValueError("Parquet changed inventory records or values")
            fd = os.open(parquet, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            created.append(parquet)
            with os.fdopen(fd, "wb") as target, local_parquet.open("rb") as closed:
                shutil.copyfileobj(closed, target, length=1024**2)
                target.flush()
                os.fsync(target.fileno())
        return count
    except BaseException:
        for path in created:
            path.unlink(missing_ok=True)
        raise
