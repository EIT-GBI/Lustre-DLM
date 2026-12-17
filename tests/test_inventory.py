"""The production conversion preserves metadata, errors and duplicate rows."""

import json
from collections import Counter
from itertools import pairwise

import duckdb
import pytest

from pipelines import inventory


def row(path="/scratch/file", **fields):
    return {
        "name": path.rsplit("/", 1)[-1], "path": path, "code": 0,
        "st_size": 7, "st_atime": 1700000000.0,
        "st_mtime": 1700000000.0, "st_ctime": 1700000000.0,
        "st_atime_ns": 1700000000000000001,
        "st_mtime_ns": 1700000000000000002,
        "st_ctime_ns": 1700000000000000003,
        "st_mode": 33184, "st_uid": 150001, "st_gid": 150099,
        "st_nlink": 1, "st_ino": 1001, **fields,
    }


def read_parquet(path):
    with duckdb.connect() as db:
        relation = db.read_parquet(str(path))
        names, types = relation.columns, relation.types
        return [{
            name: json.loads(value) if str(kind) == "JSON" and value is not None else value
            for name, kind, value in zip(names, types, values)
        } for values in relation.fetchall()]


def convert(tmp_path, rows, source_root="/scratch"):
    source = tmp_path / "raw.jsonl"
    source.write_text("".join(json.dumps(item) + "\n" for item in rows))
    output, parquet = tmp_path / "completed.jsonl", tmp_path / "completed.parquet"
    assert inventory.write_pair(source, output, parquet, source_root) == len(rows)
    jsonl = [json.loads(line) for line in output.read_text().splitlines()]
    restored = read_parquet(parquet)
    fingerprint = lambda values: Counter(json.dumps(value, sort_keys=True) for value in values)
    assert fingerprint(jsonl) == fingerprint(restored)
    assert output.stat().st_mode & 0o777 == 0o600
    assert parquet.stat().st_mode & 0o777 == 0o600
    assert [json.loads(line) for line in source.read_text().splitlines()] == rows
    return jsonl, restored, parquet


def test_exact_nanoseconds_unsigned_inode_mixed_uids_paths_and_duplicates(tmp_path):
    older = row('/scratch/a "quoted"\nα', st_uid=150002, st_ino=2**64 - 1)
    newer = row("/scratch/z", st_ctime_ns=1700000000000000004, st_uid=0)
    rows = [newer, older, older, row("/scratch/../odd", code=13)]
    jsonl, restored, parquet = convert(tmp_path, rows)
    assert len(restored) == 4
    assert [item["st_uid"] for item in jsonl] == [0, 150002, 150002, 150001]
    assert [(item["last_used"], item["path"]) for item in restored] == sorted(
        (item["last_used"], item["path"]) for item in jsonl
    )
    assert restored[1]["st_ino"] == 2**64 - 1
    with duckdb.connect() as db:
        relation = db.read_parquet(str(parquet))
        types = dict(zip(relation.columns, relation.types))
    assert str(types["st_ino"]) == "UBIGINT"
    assert str(types["last_used"]) == "BIGINT"


@pytest.mark.parametrize("invalid", [None, "invalid", True, 1.5, 2**63])
def test_invalid_timestamp_is_preserved_with_null_last_used(tmp_path, invalid):
    bad = row("/scratch/error", st_ctime_ns=invalid, code=13)
    jsonl, restored, _ = convert(tmp_path, [bad, row()])
    assert jsonl[0]["st_ctime_ns"] == invalid
    assert jsonl[0]["last_used"] is None
    assert restored[-1]["path"] == "/scratch/error"
    assert restored[-1]["last_used"] is None


def test_missing_metadata_and_new_source_fields_are_not_dropped(tmp_path):
    rows = [row(extra={"flag": True, "values": [1, None, "two"]}),
            {"path": "/scratch/unreadable", "name": "unreadable", "code": 13}]
    jsonl, restored, _ = convert(tmp_path, rows)
    assert jsonl[0]["extra"] == rows[0]["extra"]
    assert jsonl[1]["extra"] is None
    assert restored[-1]["st_uid"] is None
    assert restored[-1]["last_used"] is None
    assert restored[-1]["code"] == 13


def test_existing_source_roots_are_preserved_without_guessing_uid(tmp_path):
    rows = [row("/personal/bob/alice", source_root="/personal/bob"),
            row("/project/shared/alice", source_root="/project/shared")]
    jsonl, _, _ = convert(tmp_path, rows, source_root=None)
    assert [entry["source_root"] for entry in jsonl] == [
        "/personal/bob", "/project/shared",
    ]


def test_empty_inventory_still_produces_typed_parquet(tmp_path):
    jsonl, restored, parquet = convert(tmp_path, [])
    assert jsonl == restored == []
    with duckdb.connect() as db:
        relation = db.read_parquet(str(parquet))
        assert str(relation.types[relation.columns.index("last_used")]) == "BIGINT"


@pytest.mark.parametrize("text", [
    "{broken}\n", "[]\n", '{"path":"a","path":"b"}\n',
    '{"path":"a","st_atime_ns":NaN}\n',
])
def test_malformed_json_never_replaces_or_leaves_pair_files(tmp_path, text):
    raw = tmp_path / "raw.jsonl"
    raw.write_text(text)
    output, parquet = tmp_path / "out.jsonl", tmp_path / "out.parquet"
    with pytest.raises((TypeError, ValueError)):
        inventory.write_pair(raw, output, parquet, "/scratch")
    assert raw.read_text() == text
    assert not output.exists() and not parquet.exists()


@pytest.mark.parametrize("fields", [
    {"last_used": 0}, {"source_root": "/different"},
])
def test_conflicting_derived_metadata_is_not_silently_overwritten(tmp_path, fields):
    raw = tmp_path / "raw.jsonl"
    raw.write_text(json.dumps(row(**fields)) + "\n")
    with pytest.raises(ValueError):
        inventory.write_pair(raw, tmp_path / "out.jsonl", tmp_path / "out.parquet", "/scratch")
    assert sorted(path.name for path in tmp_path.iterdir()) == ["raw.jsonl"]


def test_sort_uses_bounded_groups_zstd_and_age_statistics(tmp_path, monkeypatch):
    monkeypatch.setattr(inventory, "ROW_GROUP_SIZE", 2048)
    monkeypatch.setenv("LUSTRE_DLM_DUCKDB_MEMORY", "128MB")
    rows = [row(f"/scratch/{index:05}", st_ctime_ns=1700000000000000000 + index)
            for index in range(5000, 0, -1)]
    _, restored, parquet = convert(tmp_path, rows)
    assert [item["last_used"] for item in restored] == sorted(item["last_used"] for item in restored)
    with duckdb.connect() as db:
        metadata = db.execute("""
            SELECT row_group_num_rows, compression, stats_min, stats_max
            FROM parquet_metadata(?) WHERE path_in_schema = 'last_used'
            ORDER BY row_group_id
        """, [str(parquet)]).fetchall()
    assert sum(group[0] for group in metadata) == 5000
    assert all(0 < group[0] <= 2048 and group[1] == "ZSTD" for group in metadata)
    assert all(group[2] is not None and group[3] is not None for group in metadata)
    assert all(int(left[3]) <= int(right[2]) for left, right in pairwise(metadata))


def test_failed_conversion_cleans_pair_and_node_local_spills(tmp_path, monkeypatch):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(inventory.tempfile, "tempdir", str(scratch))
    raw = tmp_path / "raw.jsonl"
    raw.write_text(json.dumps(row()) + "\n")

    def fail(*args, **kwargs):
        raise RuntimeError("simulated DuckDB failure")

    monkeypatch.setattr(duckdb, "connect", fail)
    with pytest.raises(RuntimeError, match="simulated"):
        inventory.write_pair(raw, tmp_path / "out.jsonl", tmp_path / "out.parquet", "/scratch")
    assert not list(scratch.iterdir())
    assert sorted(path.name for path in tmp_path.iterdir()) == ["raw.jsonl", "scratch"]


def test_unrepresentable_path_fails_without_losing_raw_record(tmp_path):
    raw = tmp_path / "raw.jsonl"
    content = json.dumps(row("/scratch/invalid\udcff")) + "\n"
    raw.write_text(content)
    with pytest.raises(duckdb.InvalidInputException):
        inventory.write_pair(raw, tmp_path / "out.jsonl", tmp_path / "out.parquet", "/scratch")
    assert raw.read_text() == content
    assert sorted(path.name for path in tmp_path.iterdir()) == ["raw.jsonl"]


def test_existing_parquet_is_never_overwritten_or_cleaned(tmp_path):
    raw = tmp_path / "raw.jsonl"
    raw.write_text(json.dumps(row()) + "\n")
    parquet = tmp_path / "existing.parquet"
    parquet.write_bytes(b"existing data")
    with pytest.raises(FileExistsError):
        inventory.write_pair(raw, tmp_path / "out.jsonl", parquet, "/scratch")
    assert parquet.read_bytes() == b"existing data"
    assert not (tmp_path / "out.jsonl").exists()
