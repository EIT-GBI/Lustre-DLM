import base64
import hashlib
import json
import os
import sqlite3
from pathlib import Path
import subprocess
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

from pipelines import run_usage


class RunUsage(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        self.root = self.base / "lustre" / "alice"
        self.root.mkdir(parents=True)
        self.inventory = self.base / "inventory"
        self.output = self.base / "home" / "alice" / ".gbi" / "usage.sqlite3"
        self.output.parent.mkdir(parents=True)
        self.args = SimpleNamespace(
            root=str(self.root), inventory_dir=str(self.inventory), output=str(self.output),
            threads=4, processes=2, nodes=3,
            fss_usage=None,
            stat_command=str(self.base / "stat_srun"),
            publisher=str(self.base / "usage.py"),
        )

    def tearDown(self):
        self.temp.cleanup()

    @patch("pipelines.run_usage.revision", return_value="abc123")
    @patch("pipelines.run_usage.subprocess.run")
    def test_opt_in_success_converts_scan_then_publishes_report_and_manifest(self, run, _revision):
        self.args.parquet = True
        def command(argv, **_kwargs):
            if Path(argv[0]).name == "stat_srun":
                output = Path(next(value.removeprefix("--outfile=") for value in argv
                                   if value.startswith("--outfile=")))
                output.write_text('{"path":"x","st_size":1,"code":0}\n')
            else:
                with sqlite3.connect(self.output) as db:
                    db.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT)")
                    db.executemany("INSERT INTO metadata VALUES (?, ?)", [
                        ("entries", "7"), ("apparent_bytes", "4096"),
                        ("snapshot_at", "2026-09-30T00:00:00+00:00"),
                    ])
            return SimpleNamespace(returncode=0, stdout="")

        run.side_effect = command
        self.inventory.mkdir(mode=0o700)
        older = self.inventory / "lustre-20260923T000000Z-00000000.jsonl"
        older.write_text("old\n")
        manifest = run_usage.run(self.args)
        payload = json.loads(manifest.read_text())
        self.assertEqual(payload["status"], "complete")
        self.assertEqual(payload["revision"], "abc123")
        self.assertEqual(Path(payload["report"]), self.output.resolve())
        self.assertTrue(Path(payload["inventory"]).is_file())
        self.assertTrue(Path(payload["parquet"]).is_file())
        self.assertEqual(payload["entries"], 1)
        converted = json.loads(Path(payload["inventory"]).read_text())
        self.assertIsNone(converted["last_used"])
        self.assertEqual(converted["source_root"], str(self.root.resolve()))
        self.assertEqual(run.call_count, 2)
        self.assertIn("--threads=4", run.call_args_list[0].args[0])
        self.assertNotIn("--fss-carry-forward", run.call_args_list[1].args[0])
        self.assertEqual((payload["report_entries"], payload["report_apparent_bytes"]),
                         ("7", "4096"))
        self.assertGreater(payload["report_bytes"], 0)
        self.assertFalse(older.exists())
        self.assertEqual([path.name for path in self.inventory.glob("lustre-*.jsonl")],
                         [Path(payload["inventory"]).name])

    @patch("pipelines.run_usage.write_pair")
    @patch("pipelines.run_usage.revision", return_value="abc123")
    @patch("pipelines.run_usage.subprocess.run")
    def test_default_keeps_original_raw_inventory_and_manifest(self, run, _revision, convert):
        raw = '{"path":"original","st_size":1,"code":0}\n'

        def command(argv, **_kwargs):
            if Path(argv[0]).name == "stat_srun":
                path = next(value.removeprefix("--outfile=") for value in argv
                            if value.startswith("--outfile="))
                Path(path).write_text(raw)
            else:
                with sqlite3.connect(self.output) as db:
                    db.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT)")
            return SimpleNamespace(returncode=0, stdout="")

        run.side_effect = command
        payload = json.loads(run_usage.run(self.args).read_text())
        convert.assert_not_called()
        self.assertEqual(Path(payload["inventory"]).read_text(), raw)
        self.assertNotIn("parquet", payload)
        self.assertNotIn("entries", payload)
        self.assertFalse(list(self.inventory.glob("*.parquet")))

    @patch("pipelines.run_usage.subprocess.run",
           side_effect=subprocess.CalledProcessError(1, ["scan"]))
    def test_scan_failure_retains_previous_outputs_and_removes_pending(self, _run):
        self.inventory.mkdir(mode=0o700)
        previous_manifest = self.inventory / "latest.json"
        run_usage.write_manifest(previous_manifest, {"status": "complete"})
        before = previous_manifest.read_bytes()
        self.output.write_bytes(b"old sqlite")
        with self.assertRaises(subprocess.CalledProcessError):
            run_usage.run(self.args)
        self.assertEqual(previous_manifest.read_bytes(), before)
        self.assertEqual(self.output.read_bytes(), b"old sqlite")
        self.assertFalse(list(self.inventory.glob(".*.jsonl")))

    @patch("pipelines.run_usage.subprocess.run",
           side_effect=subprocess.CalledProcessError(1, ["scan"]))
    def test_unfinished_inventory_of_a_killed_run_is_removed_under_the_lock(self, _run):
        self.inventory.mkdir(mode=0o700)
        stale = self.inventory / ".lustre-20260930T184557Z-bdb332e3-m895l4mr.jsonl"
        stale.write_text("partial\n")
        kept = self.inventory / "lustre-20260923T000000Z-00000000.jsonl"
        kept.write_text("complete\n")
        with self.assertRaises(subprocess.CalledProcessError):
            run_usage.run(self.args)
        self.assertFalse(stale.exists())
        self.assertTrue(kept.exists())

    def test_rejects_non_private_inventory_directory(self):
        self.inventory.mkdir(mode=0o755)
        with self.assertRaisesRegex(ValueError, "caller-owned and private"):
            run_usage.run(self.args)

    def test_parquet_opt_in_does_not_silently_ignore_mapped_roots(self):
        self.args.parquet = True
        self.args.additional_root = ["/mnt/lustre/projects/example"]
        with self.assertRaisesRegex(ValueError, "not yet supported"):
            run_usage.run(self.args)

    def test_nonblocking_lock_rejects_overlap(self):
        self.inventory.mkdir(mode=0o700)
        lock = (self.inventory / ".collection.lock").open("a+")
        try:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(RuntimeError, "already active"):
                run_usage.run(self.args)
        finally:
            lock.close()

    @patch("pipelines.run_usage.subprocess.run")
    def test_report_failure_removes_new_pair_and_keeps_previous_pair(self, run):
        self.args.parquet = True
        self.inventory.mkdir(mode=0o700)
        previous = self.inventory / "lustre-20260923T000000Z-00000000.jsonl"
        previous.write_text("previous JSONL\n")
        previous.with_suffix(".parquet").write_bytes(b"previous Parquet")
        manifest = self.inventory / "latest.json"
        run_usage.write_manifest(manifest, {"inventory": str(previous)})
        original_manifest = manifest.read_bytes()
        self.output.write_bytes(b"previous SQLite")

        def command(argv, **_kwargs):
            if Path(argv[0]).name == "stat_srun":
                output = Path(next(value.removeprefix("--outfile=") for value in argv
                                   if value.startswith("--outfile=")))
                output.write_text('{"path":"x","st_size":1,"code":0}\n')
                return SimpleNamespace(returncode=0, stdout="")
            raise subprocess.CalledProcessError(1, argv)

        run.side_effect = command
        with self.assertRaises(subprocess.CalledProcessError):
            run_usage.run(self.args)
        self.assertEqual(manifest.read_bytes(), original_manifest)
        self.assertEqual(self.output.read_bytes(), b"previous SQLite")
        self.assertEqual(list(self.inventory.glob("lustre-*.jsonl")), [previous])
        self.assertEqual(list(self.inventory.glob("*.parquet")), [previous.with_suffix(".parquet")])
        self.assertFalse(list(self.inventory.glob(".lustre-*.jsonl")))

    def test_pruning_waits_for_verified_history_before_removing_paired_outputs(self):
        self.inventory.mkdir(mode=0o700)
        previous = self.inventory / "lustre-20260923T000000Z-00000000.jsonl"
        previous.write_text("previous JSONL\n")
        previous.with_suffix(".parquet").write_bytes(b"previous Parquet")
        keep = self.inventory / "lustre-20260930T000000Z-00000001.jsonl"
        keep.write_text("latest JSONL\n")
        run_usage.prune_inventories(self.inventory, keep)
        self.assertTrue(previous.is_file())
        self.assertTrue(previous.with_suffix(".parquet").is_file())

    def test_records_marker_describes_only_closed_job_local_files(self):
        spool = self.base / "input"
        spool.mkdir(mode=0o700)
        self.output.write_bytes(b"usage fixture")
        inventory = self.base / "raw.jsonl"
        inventory.write_bytes(b'{"path":"somewhere"}\n')
        run_id = "00000000-0000-4000-8000-000000000015"
        run_usage.stage_records(spool, 310, run_id, self.output, inventory)

        marker = json.loads((spool / "complete.json").read_text())
        self.assertEqual((marker["job_id"], marker["uid"], marker["run_id"]), (310, os.getuid(), run_id))
        for kind, name in {"usage": "usage.sqlite3", "inventory": "inventory.jsonl"}.items():
            content = (spool / name).read_bytes()
            digest = base64.b64encode(hashlib.sha256(content).digest()).decode()
            self.assertEqual(marker["files"][kind], {"bytes": len(content), "sha256": digest})

    def test_records_staging_does_not_emit_a_marker_on_an_oversized_inventory(self):
        spool = self.base / "input"
        spool.mkdir(mode=0o700)
        self.output.write_bytes(b"ok")
        inventory = self.base / "raw.jsonl"
        inventory.write_bytes(b"over limit")
        with patch.object(run_usage, "MAX_RECORD_BYTES", 2):
            with self.assertRaisesRegex(ValueError, "unsupported single-request size"):
                run_usage.stage_records(spool, 310, "00000000-0000-4000-8000-000000000015", self.output, inventory)
        self.assertFalse((spool / "complete.json").exists())


if __name__ == "__main__":
    unittest.main()
