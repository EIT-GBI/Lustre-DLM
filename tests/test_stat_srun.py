"""Exercise placement and cleanup through the real launcher with fake roles."""

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipelines import launch_stat


PROJECT = Path(__file__).resolve().parents[1]

# The scheduler only places the two steps. The head and worker supervisors
# execute unchanged. Stand-ins for qpipe and NSM make failure timing repeatable.
STAND_IN = r'''#!/usr/bin/env python3
import json
import os
import signal
import sys
import time
from pathlib import Path

tool = Path(sys.argv[0]).name
args = sys.argv[1:]
log = Path(os.environ["FAKE_LOG"])


def event(kind, role, *details):
    with log.open("a") as out:
        print(json.dumps([kind, role, *details]), file=out)


if tool == "scontrol":
    print(os.environ["FAKE_NODES"].replace(" ", "\n"))
    sys.exit(0)
if tool == "srun":
    start = args.index(os.environ["LUSTRE_DLM_PYTHON"])
    event("step", args[start + 2], args[:start])
    os.execv(args[start], args[start:])


role = tool if tool == "orchestrator" else args[0]


def stop(_signum, _frame):
    event("term", role)
    sys.exit(0)


signal.signal(signal.SIGTERM, stop)
if role == "status":
    clients = int(Path(os.environ["CLAIMED"]).exists())
    if Path(os.environ["LOST"]).exists():
        clients = 0
    print(json.dumps({
        "bound": "127.0.0.1:12345",
        "counts": {"services": 3, "clients": clients}
    }))
    sys.exit(0)
if role == "store":
    print("127.0.0.1:23456")
    sys.exit(0)

event("start", role, args, os.getpid())
if role == "listen":
    print("nsm: admin listener on http://127.0.0.1:34567", file=sys.stderr)
elif role == "orchestrator":
    print("Orchestrator control listening on 127.0.0.1:23456", file=sys.stderr)
elif role == "claim":
    Path(os.environ["CLAIMED"]).touch()
    print("127.0.0.1:23456", flush=True)
elif role in ("coordinator", "collect", "worker"):
    # Wait for every role before injecting a failure or simulating completion.
    while True:
        rows = map(json.loads, log.read_text().splitlines())
        roles = {row[1] for row in rows if row[0] == "start"}
        if {"coordinator", "collect", "worker"} <= roles:
            break
        time.sleep(0.01)
    if role == "coordinator" and os.environ.get("LOSE_CLAIM"):
        rows = map(json.loads, log.read_text().splitlines())
        claim = next(row[3] for row in rows if row[:2] == ["start", "claim"])
        os.kill(claim, signal.SIGSTOP)
        Path(os.environ["LOST"]).touch()
    if role != "worker" or os.environ.get("WORKER_STATUS"):
        time.sleep(float(os.environ.get(role.upper() + "_DELAY", "0.1")))
        code = int(os.environ.get(role.upper() + "_STATUS", "0"))
        if role == "collect" and code == 0:
            Path(os.environ["COLLECT_MARKER"]).touch()
        sys.exit(code)
while True:
    signal.pause()
'''


@pytest.fixture
def site(tmp_path, monkeypatch):
    project = tmp_path / "project with spaces"
    pipeline = project / "pipelines"
    pipeline.mkdir(parents=True)
    shutil.copy(PROJECT / "stat_srun", project)
    shutil.copy(PROJECT / "pipelines" / "launch_stat.py", pipeline)
    (pipeline / "stat.py").write_text(STAND_IN)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    python = bin_dir / "python"
    python.symlink_to(sys.executable)
    for tool in ("scontrol", "srun", "orchestrator", "nsm"):
        executable = bin_dir / tool
        executable.write_text(STAND_IN)
        executable.chmod(0o755)

    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    monkeypatch.setenv("SLURM_JOB_NODELIST", "allocation")
    monkeypatch.delenv("SLURM_CPUS_PER_TASK", raising=False)
    monkeypatch.setenv("LUSTRE_DLM_PYTHON", str(python))
    monkeypatch.setenv("FAKE_NODES", "127.0.0.1")
    monkeypatch.setenv("FAKE_LOG", str(tmp_path / "events"))
    monkeypatch.setenv("CLAIMED", str(tmp_path / "claim"))
    monkeypatch.setenv("LOST", str(tmp_path / "lost"))
    monkeypatch.setenv("COLLECT_MARKER", str(tmp_path / "collected"))
    monkeypatch.setenv("COLLECT_DELAY", "0.5")
    return [str(project / "stat_srun"), f"--prefix={tmp_path}", "--outfile=/dev/null"]


def run(argv):
    return subprocess.run(argv, text=True, capture_output=True, timeout=15)


def events(tmp_path):
    log = tmp_path / "events"
    return [json.loads(s) for s in log.read_text().splitlines()] if log.exists() else []


def stopped(tmp_path):
    return {row[1] for row in events(tmp_path) if row[0] == "term"}


def test_rejects_missing_production_interpreter(site, monkeypatch, tmp_path):
    monkeypatch.setenv("LUSTRE_DLM_PYTHON", str(tmp_path / "missing"))
    result = run(site)
    assert result.returncode == 2
    assert "absolute executable" in result.stderr


def test_waits_for_collector_and_cleans_owned_services(site, tmp_path):
    result = run(site)
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "collected").exists()
    assert {"listen", "publish", "claim", "orchestrator", "worker"} <= stopped(tmp_path)
    assert not {"coordinator", "collect"} & stopped(tmp_path)
    coord = next(e[2] for e in events(tmp_path) if e[:2] == ["start", "coordinator"])
    assert float(coord[coord.index("--task-timeout") + 1]) == 21600
    assert int(coord[coord.index("--in-flight") + 1]) == 1_000_000


@pytest.mark.parametrize(("role", "code"), [
    ("coordinator", 17), ("collect", 19), ("worker", 23)
])
def test_role_failure_is_returned(site, tmp_path, monkeypatch, role, code):
    monkeypatch.setenv(role.upper() + "_STATUS", str(code))
    monkeypatch.setenv("COORDINATOR_DELAY", "0.1" if role == "coordinator" else "5")
    monkeypatch.setenv("COLLECT_DELAY", "0.1" if role == "collect" else "5")
    result = run(site)
    assert result.returncode == code, result.stderr
    assert {"listen", "publish", "orchestrator"} <= stopped(tmp_path)
    assert not (tmp_path / "collected").exists()


def test_sigterm_cleans_only_owned_jobs(site, tmp_path):
    env = dict(os.environ, COORDINATOR_DELAY="20", COLLECT_DELAY="20")
    with subprocess.Popen([
        sys.executable, "-c", "import time\ntime.sleep(30)"
    ]) as sentinel:
        process = subprocess.Popen(site, env=env)
        try:
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                live = {row[1] for row in events(tmp_path) if row[0] == "start"}
                if {"worker", "collect", "coordinator"} <= live:
                    break
                time.sleep(0.02)
            process.terminate()
            assert process.wait(timeout=8) == 143
            assert sentinel.poll() is None
            assert {"listen", "publish", "claim", "orchestrator",
                    "worker", "collect", "coordinator"} <= stopped(tmp_path)
        finally:
            sentinel.terminate()
            if process.poll() is None:
                process.kill()
                process.wait()


@pytest.mark.parametrize("multi", [False, True])
def test_one_selected_node_shares_both_steps(site, tmp_path, monkeypatch, multi):
    monkeypatch.setenv("SLURM_JOB_CPUS_PER_NODE", "8(x2)" if multi else "1")
    monkeypatch.setenv("FAKE_NODES", "node-a node-b" if multi else "node-a")
    result = run([*site, "--nodes=1"])
    assert result.returncode == 0, result.stderr
    steps = {row[1]: row[2] for row in events(tmp_path) if row[0] == "step"}
    assert set(steps) == {"head", "worker"}
    for args in steps.values():
        assert "--overlap" in args
        assert args[args.index("-w") + 1] == "node-a"
    assert steps["head"][steps["head"].index("-c") + 1] == ("3" if multi else "1")


@pytest.mark.parametrize(("node_cpus", "task_cpus", "expected"), [
    ("8", "2", "2"), ("8(x2)", "1", "1"), ("8", "4", "3"),
    ("1", "2", "1"), ("8", None, "3"), (None, "2", None),
])
def test_head_cpus_fit_the_job_task_allocation(
            site, tmp_path, monkeypatch, node_cpus, task_cpus, expected
        ):
    for name, value in (("SLURM_JOB_CPUS_PER_NODE", node_cpus),
                        ("SLURM_CPUS_PER_TASK", task_cpus)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    result = run([*site, "--nodes=1", "--process=1"])
    assert result.returncode == 0, result.stderr
    steps = {row[1]: row[2] for row in events(tmp_path) if row[0] == "step"}
    if expected is None:
        assert "-c" not in steps["head"]
    else:
        assert steps["head"][steps["head"].index("-c") + 1] == expected
    assert "-c" not in steps["worker"]


@pytest.mark.parametrize("task_cpus", ["", "invalid", "0", "-1", "2.5"])
def test_invalid_task_cpus_start_no_steps(site, tmp_path, monkeypatch, task_cpus):
    monkeypatch.setenv("SLURM_CPUS_PER_TASK", task_cpus)
    result = run(site)
    assert result.returncode == 2
    assert "SLURM_CPUS_PER_TASK must be a positive integer" in result.stderr
    assert not events(tmp_path)


def test_local_steps_ignore_slurm_task_cpus(monkeypatch):
    monkeypatch.setenv("SLURM_CPUS_PER_TASK", "invalid")
    args = SimpleNamespace(slurm=False, process=2)
    assert launch_stat.steps(args) == ([], [], "127.0.0.1", 2)


@pytest.mark.parametrize(("options", "message"), [
    (["--nodes=3"], "must fit the Slurm allocation"),
    (["--nodes=2", "--process=1"], "at least one worker per selected node"),
    (["--process=2", "--workers-per-node=1"], "not allowed with argument"),
    (["--workers-per-node=0"], "positive integer")
])
def test_invalid_placement_starts_no_steps(
            site, tmp_path, monkeypatch, options, message
        ):
    monkeypatch.setenv("FAKE_NODES", "node-a node-b")
    result = run([*site, *options])
    assert result.returncode == 2, result.stderr
    assert message in result.stderr
    assert not events(tmp_path)


def test_collector_that_never_finishes_fails_closed(site, tmp_path, monkeypatch):
    monkeypatch.setenv("COLLECT_DELAY", "30")
    monkeypatch.setenv("LUSTRE_DLM_COLLECT_GRACE", "0.2")
    result = run(site)
    assert result.returncode == 124, result.stderr
    assert "collector did not finish" in result.stderr
    assert "collect" in stopped(tmp_path)


def test_lost_nsm_worker_claim_fails_a_live_scan(site, tmp_path, monkeypatch):
    monkeypatch.setenv("COORDINATOR_DELAY", "20")
    monkeypatch.setenv("COLLECT_DELAY", "20")
    monkeypatch.setenv("LOSE_CLAIM", "1")
    result = run(site)
    assert result.returncode != 0
    assert "NSM lost a worker heartbeat" in result.stderr
    assert {"claim", "worker", "collect", "coordinator"} <= stopped(tmp_path)
