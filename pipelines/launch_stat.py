"""Launch a qpipe stat scan locally or in two steps of a Slurm allocation."""

import \
    argparse, json, math, os, re, secrets, signal, socket, subprocess, sys, \
    threading, time

from concurrent.futures import Future
from contextlib import suppress
from pathlib import Path


HERE = Path(__file__).resolve()
STAT = HERE.with_name("stat.py")
ROOT = HERE.parents[1]
STARTUP = 60
ENDPOINT = rb"([0-9.]+:[0-9]+)"
READY = b"stat: NSM services ready at "


class ScanError(Exception):
    """A scan failure with the exit status to return to the caller."""

    def __init__(self, message, code=1):
        super().__init__(message)
        self.code = 128 - code if code < 0 else code or 1


class Children:
    """Own only this launcher's children and propagate failures during waits."""

    def __init__(self, *, group_steps=False):
        self.jobs = []
        self.readers = []
        self.group_steps = group_steps
        self.groups = set()

    def start(self, name, argv, *, service=False, **options):
        proc = subprocess.Popen(
            argv, start_new_session=self.group_steps, **options
        )
        if self.group_steps:
            self.groups.add(proc.pid)
        self.jobs.append((name, proc, service))
        return proc

    def finish_group(self, proc):
        # Once the step leader exits, remove any orphaned ranks or sidecars
        # immediately. Forget its group ID before the OS can reuse it later.
        if proc.pid in self.groups:
            self.groups.remove(proc.pid)
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)

    def check(self):
        """A failed child or an early service exit ends the scan."""
        for name, proc, service in self.jobs:
            code = proc.poll()
            if code is not None:
                self.finish_group(proc)
                if code or service:
                    raise ScanError(f"{name} exited with status {code}", code)

    def until(self, done, timeout=None, message="", interval=0.05):
        """Wait for a condition while watching every child for failure."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            self.check()
            if done():
                return
            if deadline is not None and time.monotonic() >= deadline:
                raise ScanError(message, 124)
            time.sleep(interval)

    def announced(
                self, name, argv, pattern, *, service=True, stdout=False,
                env=None
            ):
        """Read the bound address or registration, then keep draining its log."""
        channel = "stdout" if stdout else "stderr"
        proc = self.start(
            name, argv, service=service, env=env, **{channel: subprocess.PIPE}
        )
        ready = Future()

        def read():
            with getattr(proc, channel) as stream:
                for line in stream:
                    if not stdout:
                        os.write(2, line)
                    if ready.done():
                        continue
                    match = re.search(pattern, line)
                    if match:
                        ready.set_result(match[1].decode())
                if not ready.done():
                    ready.set_exception(ScanError(f"{name} closed its startup stream"))

        reader = threading.Thread(target=read, daemon=True)
        self.readers.append(reader)
        reader.start()
        self.until(ready.done, STARTUP, f"timed out starting {name}")
        return proc, ready.result()

    def close(self):
        for _, proc, _ in reversed(self.jobs):
            if proc.poll() is None:
                proc.terminate()
                # Deliver the pending TERM even to a suspended heartbeat.
                proc.send_signal(signal.SIGCONT)
        # A step supervisor needs time to reap its own children first.
        deadline = time.monotonic() + (10 if self.group_steps else 5)
        for _, proc, _ in reversed(self.jobs):
            try:
                proc.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                self.finish_group(proc)
                proc.kill()
                proc.wait()
            self.finish_group(proc)
        for reader in self.readers:
            reader.join(timeout=max(0, deadline - time.monotonic()))


def network_options(host, broker_port=None):
    """Select loopback, the configured interface, or the route to the broker."""
    if host == "127.0.0.1":
        return ["--ip-version", "4", "-i", host]
    interface = os.environ.get("LUSTRE_DLM_NSM_INTERFACE")
    if interface:
        return ["--ip-version", "4", "-n", interface]
    if broker_port is not None:
        # Select the worker interface using the route to the broker.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as route:
            route.connect((host, int(broker_port)))
            host = route.getsockname()[0]
    return ["--ip-version", "4", "-i", socket.gethostbyname(host)]


def broker_status(admin):
    return json.loads(subprocess.check_output(
        ["nsm", "status", admin, "--json"], timeout=STARTUP
    ))


def start_broker(children, network, count):
    """Start NSM and return its admin address and worker-facing address."""
    # One claim and one work registration per worker, plus the two shared pipes.
    parties = str(2 * count + 2)
    os.environ["NSM_ADMIN_TOKEN"] = secrets.token_hex(16)
    _, admin = children.announced(
        "NSM broker", [
            "nsm", "listen", "--bind-port", "0", "--admin-bind", "127.0.0.1:0",
            "--max-registrations", parties, "--max-registrations-per-host",
            parties, *network
        ], rb"^nsm: admin listener on http://" + ENDPOINT
    )
    return admin, broker_status(admin)["bound"]


def publish_pipes(children, network, broker, key, count):
    """
    Start the three qpipe listeners and register their live addresses in NSM.
    """
    bind_ip = broker.split(":")[0]
    pipes = {}
    listeners = {}
    for pipe in ("work", "completions", "results"):
        # Port zero lets the OS choose a free port. Read it from the startup log.
        listeners[pipe], addr = children.announced(
            f"{pipe} pipe", ["orchestrator", f"{bind_ip}:0"],
            rb"Orchestrator control listening on " + ENDPOINT, service=False,
            env=dict(os.environ, RUST_LOG="info", RUST_LOG_STYLE="never")
        )
        pipes[pipe] = addr
        # Work claims are exclusive. All claims lead to the same work queue.
        slots = count if pipe == "work" else 1
        for _ in range(slots):
            children.start(f"NSM {pipe} publisher", [
                "nsm", "publish", broker, "--key", f"{key}/{pipe}",
                "--service-port", addr.split(":")[1], *network
            ], service=True)
    return pipes, listeners["work"]


def wait_for_coordinator(children, coordinator, work_listener, admin, count):
    """Watch for lost worker claims while the work queue is open."""
    next_check = time.monotonic() + 2
    while coordinator.poll() is None:
        children.check()
        # Workers release their claims normally when the work queue closes.
        if work_listener.poll() is None and time.monotonic() >= next_check:
            if broker_status(admin)["counts"]["clients"] < count:
                raise ScanError("NSM lost a worker heartbeat during the scan")
            next_check = time.monotonic() + 2
        time.sleep(0.05)


def head(
            children, host, key, count, prefix, outfile,
            task_timeout, in_flight, grace
        ):
    """
    Start the collector first. Release the root task once all workers connect.
    """
    count = int(count)
    network = network_options(host)
    admin, broker = start_broker(children, network, count)
    pipes, work_listener = publish_pipes(children, network, broker, key, count)
    children.until(
        lambda: broker_status(admin)["counts"]["services"] == count + 2,
        STARTUP, "timed out registering stat pipes with NSM", interval=0.2
    )

    role = [sys.executable, str(STAT)]
    collector = children.start("collector", [
        *role, "collect", "--results", pipes["results"], "-o", outfile,
        "--wait", str(STARTUP)
    ])
    # The launcher reads this address from stderr to start the worker ranks.
    os.write(2, READY + broker.encode() + b"\n")
    children.until(
        lambda: broker_status(admin)["counts"]["clients"] == count,
        STARTUP, f"timed out waiting for {count} NSM worker claims", interval=0.2
    )
    coordinator = children.start("coordinator", [
        *role, "coordinator", "--work", pipes["work"],
        "--completions", pipes["completions"], "--results", pipes["results"],
        "--wait", str(STARTUP), "--task-timeout", task_timeout,
        "--in-flight", in_flight, "--", prefix
    ])
    wait_for_coordinator(children, coordinator, work_listener, admin, count)
    children.until(
        lambda: collector.poll() is not None, float(grace),
        f"collector did not finish within {grace}s of the coordinator"
    )


def worker(children, broker, key, threads):
    """Hold one NSM work claim for the lifetime of a threaded qpipe worker."""
    ip, port = broker.split(":")
    _, work = children.announced(
        "NSM worker claim", [
            "nsm", "claim", broker, "--key", f"{key}/work",
            *network_options(ip, port)
        ], rb"^" + ENDPOINT + rb"\s*$", stdout=True
    )
    argv = [
        sys.executable, str(STAT), "worker", "--threads", threads, "--work", work
    ]
    for pipe in ("completions", "results"):
        addr = subprocess.check_output([
            "nsm", "store", "get", broker, "nsm_service", "--key", f"{key}/{pipe}"
        ], text=True, timeout=STARTUP).strip()
        argv.extend([f"--{pipe}", addr])
    proc = children.start("worker", [*argv, "--wait", str(STARTUP)])
    children.until(lambda: proc.poll() is not None)


def steps(args):
    """Return the two step commands, broker host and total worker count."""
    if not args.slurm:
        return [], [], "127.0.0.1", args.process

    nodelist = os.environ.get("SLURM_JOB_NODELIST")
    if not nodelist:
        raise ScanError(
            "stat_srun requires a Slurm allocation (SLURM_JOB_NODELIST)", 2
        )
    hosts = subprocess.check_output(
        ["scontrol", "show", "hostnames", nodelist], text=True
    ).splitlines()
    if not hosts:
        raise ScanError("Slurm returned an empty node list", 2)
    if args.nodes:
        if args.nodes > len(hosts):
            raise ScanError("--nodes must fit the Slurm allocation", 2)
        hosts = hosts[:args.nodes]
        if args.process and args.process < args.nodes:
            raise ScanError(
                "--process must allow at least one worker per selected node", 2
            )
    elif args.process:
        hosts = hosts[:args.process]

    count = args.process or len(hosts) * (args.workers_per_node or 1)
    per_node, extra = divmod(count, len(hosts))
    # Slurm's arbitrary distribution takes one hostname per rank. Give any
    # extra workers to the last nodes so the broker's node has the lower count.
    rank_hosts = hosts * per_node
    if extra:
        rank_hosts.extend(hosts[-extra:])

    first = hosts[0]
    # The head shares up to three CPUs, within the job's per-task allocation.
    # Slurm lists the first host's CPU count first, e.g. "8(x2),4".
    per_task = os.environ.get("SLURM_CPUS_PER_TASK")
    try:
        limit = min(3, positive(per_task)) if per_task is not None else 3
    except (ValueError, argparse.ArgumentTypeError) as error:
        raise ScanError(
            "SLURM_CPUS_PER_TASK must be a positive integer", 2
        ) from error
    cpus = re.match(r"\d+", os.environ.get("SLURM_JOB_CPUS_PER_NODE", ""))
    head_cpus = ["-c", str(min(limit, int(cpus[0])))] if cpus else []
    head_step = ["srun", "--overlap", "-N", "1", "-n", "1", *head_cpus, "-w", first]
    worker_step = [
        "srun", "--overlap", "--kill-on-bad-exit=1", "--distribution=arbitrary",
        "-n", str(count), "-w", ",".join(rank_hosts)
    ]
    host = "127.0.0.1" if len(hosts) == 1 else first
    return head_step, worker_step, host, count


def dispatch(children, args):
    """
    Launch the head, then pass its broker address to the local or Slurm workers.
    """
    env_dir = ROOT / (os.environ.get("UV_PROJECT_ENVIRONMENT") or ".venv")
    python = Path(os.environ.get("LUSTRE_DLM_PYTHON") or env_dir / "bin/python")
    if not python.is_absolute() or not python.is_file() or not os.access(python, os.X_OK):
        raise ScanError(
            "run ./setup or set LUSTRE_DLM_PYTHON to an absolute executable", 2
        )
    head_step, worker_step, host, count = steps(args)
    key = secrets.token_hex(16)
    head_proc, broker = children.announced(
        "stat head", [
            *head_step, python, str(HERE), "head", host, key, str(count),
            args.prefix, args.outfile, str(args.task_timeout),
            str(args.in_flight), str(args.collect_grace)
        ], rb"^" + READY + ENDPOINT, service=False
    )
    for _ in range(1 if args.slurm else count):
        children.start("stat worker", [
            *worker_step, python, str(HERE), "worker", broker, key, str(args.threads)
        ])
    children.until(lambda: head_proc.poll() is not None)


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def managed(operation, *args, group_steps=False):
    """Run a launcher role and reap its children on both success and failure."""
    def terminate(signum, _frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    children = Children(group_steps=group_steps)
    try:
        operation(children, *args)
        children.check()
        return 0
    except KeyboardInterrupt:
        return 130
    except ScanError as exc:
        print(f"stat: {exc}", file=sys.stderr)
        return exc.code
    except FileNotFoundError as exc:
        hint = " (run ./setup)" if exc.filename in ("nsm", "orchestrator") else ""
        print(f"stat: {exc}{hint}", file=sys.stderr)
        return 1
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"stat: {exc}", file=sys.stderr)
        return 1
    finally:
        children.close()


def launch(*, slurm):
    """Parse the scan command and supervise local processes or Slurm job steps."""
    parser = argparse.ArgumentParser(description="Scan a directory tree to JSONL.")
    parser.add_argument("--prefix", required=True, help="root of the tree to scan")
    parser.add_argument("--outfile", default="-", help="JSONL destination (default stdout)")
    parser.add_argument("--threads", type=positive, default=8, help="threads per worker")
    if slurm:
        parser.add_argument(
            "--nodes", type=positive, metavar="N",
            help="use the first N allocated nodes, including the coordinator's node"
        )
        workers = parser.add_mutually_exclusive_group()
        workers.add_argument(
            "--workers-per-node", type=positive, metavar="N",
            help="worker processes on each selected node (default 1 per node)"
        )
        workers.add_argument(
            "--process", type=positive, metavar="TOTAL",
            help="total workers to spread evenly across the selected nodes"
        )
    else:
        parser.add_argument(
            "--process", type=positive, default=1, help="total worker processes (default 1)"
        )
    parser.add_argument(
        "--in-flight", type=positive,
        default=os.environ.get("LUSTRE_DLM_IN_FLIGHT", "1000000"),
        help="coordinator in-flight limit (default 1000000)"
    )
    parser.add_argument(
        "--task-timeout", type=float,
        default=os.environ.get("LUSTRE_DLM_TASK_TIMEOUT", "21600"),
        help="seconds before retrying a directory (default 21600)"
    )
    parser.set_defaults(slurm=slurm)
    args = parser.parse_args()
    if not math.isfinite(args.task_timeout) or args.task_timeout <= 0:
        parser.error("--task-timeout must be finite and greater than zero")
    try:
        args.collect_grace = float(os.environ.get("LUSTRE_DLM_COLLECT_GRACE", "600"))
    except ValueError:
        parser.error("LUSTRE_DLM_COLLECT_GRACE must be a number of seconds")
    if not math.isfinite(args.collect_grace) or args.collect_grace < 0:
        parser.error("LUSTRE_DLM_COLLECT_GRACE must be finite and nonnegative")
    return managed(dispatch, args, group_steps=True)


if __name__ == "__main__":
    # Each step has its own environment. Find both native binaries beside
    # the selected interpreter even if Slurm resets the submission PATH.
    bin_dir = str(Path(sys.executable).parent)
    os.environ["PATH"] = os.pathsep.join([bin_dir, os.environ.get("PATH", os.defpath)])
    os.environ.setdefault("TOKIO_WORKER_THREADS", "1")
    operation = {"head": head, "worker": worker}[sys.argv[1]]
    sys.exit(managed(operation, *sys.argv[2:]))
