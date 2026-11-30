"""Run the real launcher, qpipe roles and publisher on a small local tree.

srun starts the requested number of ranks on loopback, so every worker
registers independently with the real broker.
"""

import importlib.util
import json
import os
from pathlib import Path
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import textwrap
import unittest

PROJECT = Path(__file__).parents[1]
def run(argv, env, timeout):
    """On timeout, let the launcher terminate its owned steps and ranks."""
    process = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               start_new_session=True)
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=5)
        raise
    if process.returncode:
        raise subprocess.CalledProcessError(process.returncode, argv, stdout, stderr)
    return stdout, stderr


HAVE_RUNTIME = (
    importlib.util.find_spec("qpipe") is not None
    and (Path(sys.executable).parent / "orchestrator").exists()
    and (Path(sys.executable).parent / "nsm").exists()
)
HAVE_USAGE = importlib.util.find_spec("duckdb") is not None


@unittest.skipUnless(HAVE_RUNTIME, "needs the stat environment installed by ./setup")
class ScanEndToEnd(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name).resolve()
        bin_dir = self.base / "bin"
        bin_dir.mkdir()
        (bin_dir / "scontrol").write_text(
            f"#!{sys.executable}\nimport sys\nprint(*sys.argv[-1].split(','), sep='\\n')\n"
        )
        (bin_dir / "srun").write_text(textwrap.dedent(f"""
            #!{sys.executable}
            import os, signal, subprocess, sys
            argv = sys.argv[1:]
            start = argv.index({sys.executable!r})
            count = int(argv[argv.index("-n") + 1])
            hosts = argv[argv.index("-w") + 1].split(",")
            role  = argv[start + 2]
            if role == "worker":
                assert "--distribution=arbitrary" in argv and "-N" not in argv
            assert "--overlap" in argv and len(hosts) == count
            print("srun", role, *hosts, file=sys.stderr, flush=True)
            if count == 1:
                os.environ["SLURMD_NODENAME"] = hosts[0]
                os.execv(argv[start], argv[start:])

            def stop(_signal, _frame):
                sys.exit(143)

            signal.signal(signal.SIGTERM, stop)
            ranks = []
            try:
                for host in hosts:
                    ranks.append(subprocess.Popen(
                        argv[start:], env=dict(os.environ, SLURMD_NODENAME=host)
                    ))
                for rank in ranks:
                    if code := rank.wait():
                        sys.exit(code)
            finally:
                for rank in ranks:
                    if rank.poll() is None:
                        rank.terminate()
                for rank in ranks:
                    rank.wait(timeout=8)
        """).lstrip())
        for path in bin_dir.iterdir():
            path.chmod(path.stat().st_mode | stat.S_IXUSR)
        self.env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}",
                        SLURM_JOB_NODELIST="127.0.0.1", LUSTRE_DLM_PYTHON=sys.executable,
                        LUSTRE_DLM_REVISION="test")
        self.root = self.base / "lustre" / "alice"
        (self.root / "results" / "nested").mkdir(parents=True)
        (self.root / "results" / "a.bin").write_bytes(b"x" * 1000)
        (self.root / "results" / "nested" / "b.bin").write_bytes(b"y" * 24)
        (self.root / "notes.txt").write_text("hello")

    def tearDown(self):
        self.temp.cleanup()

    def test_local_workers_write_only_records_to_stdout(self):
        root = self.base / "local tree"
        (root / "empty").mkdir(parents=True)
        (root / "input").write_bytes(b"123")
        (root / "link").symlink_to("empty")
        env = self.env.copy()
        del env["SLURM_JOB_NODELIST"]
        stdout, _ = run([
            str(PROJECT / "stat"), f"--prefix={root}", "--process=2", "--threads=2"
        ], env, 30)
        records = [json.loads(line) for line in stdout.splitlines()]
        self.assertCountEqual(
            [r["path"] for r in records], [str(root), *map(str, root.iterdir())]
        )
        sizes = {r["name"]: r["st_size"] for r in records}
        self.assertEqual(sizes["input"], 3)
        self.assertEqual(sizes["link"], os.lstat(root / "link").st_size)

    def test_launcher_scans_every_entry(self):
        hosts = ["127.0.0.1", "worker-a", "worker-b"]
        env = dict(self.env, SLURM_JOB_NODELIST=",".join(hosts))
        expected_paths = [str(self.root), *map(str, self.root.rglob("*"))]
        for options, counts in [
            (["--workers-per-node=3"], [3, 3, 3]),
            (["--nodes=2", "--process=5"], [2, 3, 0]),
            (["--process=2"], [1, 1, 0]),
            ([], [1, 1, 1])
        ]:
            with self.subTest(options=options):
                count = sum(counts)
                output = self.base / f"scan-{count}.jsonl"
                _, stderr = run([
                    str(PROJECT / "stat_srun"), f"--prefix={self.root}",
                    f"--outfile={output}", "--threads=2", *options
                ], env, 45)
                head, workers = [
                    line.split() for line in stderr.decode().splitlines()
                    if line.startswith("srun ")
                ]
                self.assertEqual(head, ["srun", "head", hosts[0]])
                self.assertEqual(workers[:2], ["srun", "worker"])
                self.assertCountEqual(
                    workers[2:],
                    [host for host, n in zip(hosts, counts) for _ in range(n)]
                )
                self.assertEqual(stderr.count(b"nsm: client registered as "), count)
                with output.open() as records:
                    self.assertCountEqual(
                        [json.loads(line)["path"] for line in records], expected_paths
                    )

    def test_two_collections_on_one_node_use_separate_pipes(self):
        outputs = [self.base / "a.jsonl", self.base / "b.jsonl"]
        roots = [self.base / "first tree", self.base / "second tree"]
        for root in roots:
            root.mkdir()
            (root / "file").touch()
        # Log to files: two chatty launchers on pipes read one after the other
        # would block on a full pipe buffer.
        logs = [(self.base / f"{output.stem}.log").open("wb") for output in outputs]
        runs = [subprocess.Popen([str(PROJECT / "stat_srun"), f"--prefix={root}",
                                  f"--outfile={output}", "--threads=2"],
                                 env=self.env, stdout=subprocess.DEVNULL, stderr=log,
                                 start_new_session=True)
                for root, output, log in zip(roots, outputs, logs)]
        try:
            for launcher, log in zip(runs, logs):
                launcher.wait(timeout=120)
                log.close()
                self.assertEqual(launcher.returncode, 0,
                                 Path(log.name).read_text(errors="replace")[-2000:])
        finally:
            for launcher in runs:
                if launcher.poll() is None:
                    launcher.terminate()
                    launcher.wait(timeout=15)
            for log in logs:
                log.close()
        for root, output in zip(roots, outputs):
            self.assertCountEqual(
                [json.loads(line)["path"] for line in output.read_text().splitlines()],
                [str(root), str(root / "file")]
            )

    @unittest.skipUnless(HAVE_USAGE, "needs the usage extra")
    def test_entrypoint_publishes_report_and_manifest(self):
        inventory = self.base / "inventory"
        report = self.base / "home" / ".gbi" / "usage.sqlite3"
        report.parent.mkdir(parents=True)
        run([sys.executable, str(PROJECT / "pipelines" / "run_usage.py"),
             "--root", str(self.root), "--inventory-dir", str(inventory),
             "--output", str(report), "--threads", "2"], self.env, 180)
        manifest = json.loads((inventory / "latest.json").read_text())
        self.assertEqual(manifest["status"], "complete")
        self.assertEqual(manifest["revision"], "test")
        with sqlite3.connect(report) as db:
            metadata = dict(db.execute("SELECT key, value FROM metadata"))
        self.assertEqual(metadata["status"], "complete")
        self.assertEqual(manifest["report_entries"], metadata["entries"])
        self.assertGreaterEqual(int(metadata["entries"]), 5)


if __name__ == "__main__":
    unittest.main()


@unittest.skipUnless(HAVE_RUNTIME and os.getuid() != 0, "needs the project environment, not root")
class UnreadableDirectory(ScanEndToEnd):
    """An owner scan meets a folder it may not open: publish, but as partial."""

    def setUp(self):
        super().setUp()
        self.locked = self.root / "service-owned"
        self.locked.mkdir()
        (self.locked / "hidden.bin").write_bytes(b"z" * 10)
        self.locked.chmod(0)

    def tearDown(self):
        self.locked.chmod(0o700)
        super().tearDown()

    def test_launcher_scans_every_entry(self):
        output = self.base / "scan.jsonl"
        run([str(PROJECT / "stat_srun"), f"--prefix={self.root}",
             f"--outfile={output}", "--threads=2"], self.env, 120)
        records = {json.loads(line)["path"]: json.loads(line) for line in output.read_text().splitlines()}
        self.assertEqual(records[str(self.locked)]["code"], 13)
        self.assertNotIn(str(self.locked / "hidden.bin"), records)

    @unittest.skipUnless(HAVE_USAGE, "needs the usage extra")
    def test_entrypoint_publishes_report_and_manifest(self):
        inventory = self.base / "inventory"
        report = self.base / "home" / ".gbi" / "usage.sqlite3"
        report.parent.mkdir(parents=True)
        run([sys.executable, str(PROJECT / "pipelines" / "run_usage.py"),
             "--root", str(self.root), "--inventory-dir", str(inventory),
             "--output", str(report), "--threads", "2"], self.env, 180)
        manifest = json.loads((inventory / "latest.json").read_text())
        self.assertEqual((manifest["report_status"], manifest["report_unreadable_directories"]),
                         ("partial", "1"))
        with sqlite3.connect(report) as db:
            metadata = dict(db.execute("SELECT key, value FROM metadata"))
        self.assertEqual((metadata["status"], metadata["complete_input"]), ("partial", "false"))
