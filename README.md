# Lustre-DLM

Inventory a Lustre directory tree, summarize folder usage, or explore file
timestamps in Jupyter.

## How the stat pipeline works

1. **Start the scan.** `./stat` runs locally. `./stat_srun` runs the same
   pipeline across a Slurm allocation. The head process starts an NSM broker and
   three qpipe queues. Workers use the broker to find the queues and send
   heartbeats. Once every worker has connected, the coordinator puts the
   root directory (`--prefix`) on the **work** queue.
2. **Walk one directory per task.** A worker lists its assigned directory.
   It sends child directory paths back in batches on the **completions**
   queue, followed by the task outcome. The coordinator schedules those
   children. Workers record symlinks encountered in a listing without
   following them.
3. **Record what was visible.** Workers send metadata for entries, including
   the directory itself, on the **results** queue. Each row has `name`,
   `path` and `code`. Successful rows (`0`) include apparent bytes
   (`st_size`) and Unix timestamps in seconds for access (`st_atime`),
   content modification (`st_mtime`) and metadata change (`st_ctime`).
   An unreadable directory gets code `13` with its own metadata. Its
   contents are unknown. A failed entry lookup gets code `1`. Entries that
   disappear before inspection are skipped.
4. **Finish the inventory.** The collector writes one JSON object per line to
   stdout or `--outfile`. Workers run concurrently, so row order can vary.
   A retried task can repeat rows it already emitted. A successful launcher
   exit means the coordinator has finished and the collector has drained the
   results queue.

The publisher totals apparent bytes by folder in a [SQLite report](#fast-folder-reports-for-gbi).
For timestamp analysis, `ProcessStat` writes successful rows to `code_0.arrow`
for the [Jupyter notebooks](analysis/README.md).

## Scan a directory tree

Run setup once on the scanner host or shared filesystem. It uses `uv` for
the locked Python dependencies and `curl` for the SHA-256-verified NSM binary
(Linux or macOS, x86-64 or ARM64). The checkout defaults to free-threaded
Python 3.15. [NSM release](https://github.com/JBlaschke/nsm_rs/releases/tag/v0.1.1)

Scan locally with two worker processes and eight threads each. Diagnostics
go to stderr.

```sh
./setup
./stat --prefix=/path/to/tree --process=2 --threads=8 --outfile=scan.jsonl
```

Inside a three-node Slurm allocation, this starts nine workers. The first
node also hosts the head in an overlapping job step. Every node needs the
checkout, venv and scan root at the same paths.

```sh
./stat_srun --prefix=/mnt/lustre/project --outfile=scan.jsonl \
    --workers-per-node=3 --threads=8
```

| Control | Meaning |
| --- | --- |
| `--nodes=N` | Use the first N allocated nodes. Slurm defaults to one worker on each allocated node. |
| `--process=N` | Spread N workers across the selected nodes. With three nodes and eight workers the split is 2, 3, 3. If only `--process` is given, use at most N nodes. |
| `--workers-per-node`, `--threads` | Size these together. Each active directory scan can buffer a million child paths. The head also needs space for queued work and the collector. |
| `--in-flight`, `--task-timeout` | Limit outstanding tasks (default 1,000,000) and seconds before retry (21,600). Set defaults with `LUSTRE_DLM_IN_FLIGHT` and `LUSTRE_DLM_TASK_TIMEOUT`. |
| `LUSTRE_DLM_COLLECT_GRACE` | Seconds allowed for the collector to drain after the coordinator exits (default 600). |
| `LUSTRE_DLM_NSM_INTERFACE` | IPv4 interface for multi-node scans. Local and single-node scans use loopback. Losing a worker heartbeat while the work queue is open fails the scan. |
| `LUSTRE_DLM_PYTHON` | Absolute Python executable for a prebuilt environment with the scan dependencies. |

## Fast folder reports for GBI

`gbi data usage` reads an indexed SQLite summary. Run the publisher as the
owner of the directory you want to summarize. It accepts scanner JSONL,
a Parquet file, or a Parquet dataset directory. Supply the scan timestamp
with its timezone. Pass `--completed` after the scanner exits successfully.

```sh
./setup --python 3.14 --extra usage
.venv/bin/python pipelines/usage.py \
    --input /path/to/lustre_2026.09.20.4.parquet \
    --root /mnt/lustre/users/alice \
    --output /mnt/gbi-shared/home/alice/.gbi/usage.sqlite3 \
    --completed --snapshot-at 2026-09-20T15:53:30Z
```

The default output is `~/.gbi/usage.sqlite3` in the owner's home. Only the
publisher needs DuckDB. The GBI reader uses Python's standard library.

### What a folder total includes

Each inventory row contributes one entry and its apparent size in bytes.
This includes directory metadata and symlink lengths. Hard links count once
per recorded path. Live Lustre quotas measure allocated storage. The report
infers folders from descendants, so an empty directory contributes to its
parent's total but has no separate folder row.

| Inventory under the selected root | Publication |
| --- | --- |
| All selected rows are valid and accessible | `complete` |
| A directory has code 13 and valid metadata | `partial`. The directory counts, its descendants are unknown, and `unreadable_directories` counts such directories. |
| Another failed row, missing size, invalid path, invalid timestamp, or changing input | Publication fails. Readers keep the previous report. |

### How publication works

1. DuckDB selects the root and paths below its slash boundary. It validates
   the rows and groups them by immediate parent in temporary Parquet.
2. The publisher assigns each known directory's metadata to that directory,
   then adds subtree totals from children to parents. The root totals must
   match the selected inventory before the folder index is built.
3. SQLite closes the report on worker-local scratch. The publisher copies it
   into a private file (0600) beside the destination, rechecks the source
   files, then atomically replaces the report. The destination directory must
   be caller-owned and writable only by its owner.

For large inventories, publish on an allocated CPU worker. Point `TMPDIR` at
local disk with room for the database and DuckDB spill files. Some clusters
mount `/tmp` in RAM. DuckDB uses one thread and can read just the owner's
partition if given that subset.

**SQLite format, version 1.** `directories(path, parent_path, apparent_bytes,
entries)` holds subtree totals. Paths are relative to the owner root, stored
as `.` with an empty parent. A parent/size index supports ranked folder
queries. `metadata(key, value)` holds the schema version, owner UID, root,
source and totals. `status`, `complete_input` and `unreadable_directories`
describe coverage. `snapshot_at` dates the scan. `published_at` dates the
report. GBI opens it read-only.

The nightly collector can pass `--nightly-run-id` to add `lifecycle_files` to
the same database. Both tables use the completed inventory from that run.
The existing folder report schema and totals are preserved. The inventory
retains its original timestamp fields and adds precise nanosecond timestamps,
type/mode, UID, GID, link count and inode. The lifecycle table indexes
`last_used` and the parent directory. Each timestamp is UTC with nine
fractional digits. The scanner includes regular files owned by the caller
that could enter the notice window in the next 24 hours, using 90 unused
days and a 30-day lookahead. `metadata` identifies the run, policy, inventory
schema and lifecycle schema. A partial inventory remains a partial report.
SQLite records the inode's 64 bits as a signed integer. Interpret it modulo
2⁶⁴ when comparing it with an unsigned inode from the filesystem.
The Prefect worker can also pass `--stage-records` in a Slurm job with the
maintained records prolog. Before releasing the inventory lock, the runner
copies the closed report and raw JSONL into its job-local input directory and
writes a completion marker with sizes and SHA-256 digests. A staging failure
appears in the nightly manifest. The existing SQLite report remains readable.

## Schedule-ready collection

The nightly Prefect flow `storage-usage` in gbi-data-platform runs
`pipelines/run_usage.py` for each owner inside a Slurm allocation. A pinned
Lmod module provides the wrapper, its uv-managed Python, the locked
dependencies, NSM 0.1.1, and the release revision. Module builds must run
`setup --extra usage` with `UV_PROJECT_ENVIRONMENT` set to the versioned venv,
so NSM is installed beside its Python and qpipe executables.
[GBI software modules](https://github.com/EIT-GBI/GBI-Compute-Software-Modules)

```sh
/mnt/gbi-shared/software/lustre-dlm/0.2.8/bin/lustre-dlm-usage \
    --root /mnt/lustre/users/OWNER \
    --inventory-dir /mnt/lustre/users/OWNER/.gbi/inventory \
    --output /mnt/lustre/users/OWNER/.gbi/usage.sqlite3 \
    --threads 16 --processes 2
```

For development, use `.venv/bin/python pipelines/run_usage.py` with the same
arguments after installing the `usage` extra. The production wrapper sets
`LUSTRE_DLM_PYTHON` and `LUSTRE_DLM_REVISION`.

### Matching JSONL and Parquet

Pass **`--parquet`** to opt in to conversion in the ordinary single-root
runner. It calls `pipelines/inventory.py` after the scanner finishes and
before publishing its usage report. It writes the
completed JSONL and a matching `.parquet` file, then adds `parquet` and the
full `entries` count to `latest.json`. Existing `inventory`, report fields,
SQLite totals and FSS observations keep their meaning. The stat scanner is
unchanged; conversion reads only its completed metadata, never file contents.
Without `--parquet`, the original raw JSONL, SQLite and manifest path is
unchanged and no conversion runs. The switch remains off until verified
Object Storage history acknowledgements and latest-only cleanup are integrated.
It cannot yet be combined with `--additional-root`.

For an already captured fixture, use the same production converter directly:

```python
from pipelines.inventory import write_pair

write_pair("raw.jsonl", "completed.jsonl", "completed.parquet", "/scratch/root")
```

Omit the final argument only when each row already contains `source_root`,
as in the agreed multi-root fixture. Output paths must not already exist.

Each JSONL row gains the scan's `source_root` and `last_used`, the exact
maximum of `st_atime_ns`, `st_mtime_ns` and `st_ctime_ns`. All three must be
signed int64 epoch-nanosecond integers; otherwise `last_used` is null. Keep
the original seconds, nanoseconds, mode/type, UID/GID, link count, inode,
error code and any additional fields. Missing fields become explicit nulls
in both formats. No rows are filtered or deduplicated, including rows with
another UID or an error. An existing conflicting derived value fails the
conversion instead of being silently overwritten.

Parquet sorts `last_used ASC NULLS LAST, path ASC` with ZSTD and row groups
of at most 122,880 rows, including per-column statistics. Normal nanosecond
columns and `last_used` are `BIGINT`; inodes use `UBIGINT` to preserve the
filesystem's full 64 bits. Unexpected stat value types and extra fields use
Parquet's JSON logical type to retain their original values. Such exceptional
values are not evidence of valid metadata; consumers still require valid
stat types and complete source-root coverage. Malformed JSON or values
DuckDB cannot represent fail the attempt without advancing the manifest.

Conversion uses the existing DuckDB memory cap, one thread, and private
node-local scratch for normalization and sort spills. Temporary files are
removed on success or failure. It compares the completed Parquet's record
count and order-independent SHA-256 row multiset with the enriched JSONL,
including duplicates, before copying the closed Parquet to a private 0600
destination. A later report-publication failure removes both new files and
retains the previous pair, manifest and report.

This is the format-conversion slice. Whole-root collection and per-UID
partitioning remain separate: a per-root file can contain mixed UIDs and is
not labelled as a completed per-UID schema-3 manifest. The existing Slurm
completion marker still stages JSONL and SQLite; the coordinated v3 sealing
path must add the Parquet and complete-root provenance. Earlier completed
pairs are retained until their Object Storage history is verified; the
legacy pruner does not delete paired snapshots without that proof. Integrate
verified history publication and latest-only cleanup before enabling
`--parquet` in nightly production. Current collection locks remain in use.

Run the converter and its normal usage-runner checks with the existing usage
extra (test caches and temporary output stay outside the checkout):

```sh
UV_CACHE_DIR="${TMPDIR:-/tmp}/lustre-dlm-test-cache" PYTHONDONTWRITEBYTECODE=1 \
    uv run --no-project --python 3.14 --with pytest --with duckdb python -m pytest \
    -p no:cacheprovider -o addopts= tests/test_inventory.py tests/test_run_usage.py tests/test_usage.py
```

### Explicit mapped project and shared roots

The sealed nightly path accepts repeated `--additional-root` options. The
collector supplies the owner's current root assignments; DLM neither discovers
assignments nor changes access. Run every scan as the same owner within the
existing allocation. Each extra root must be an exact immediate
`/mnt/lustre/projects/<name>` or `/mnt/lustre/shared/<name>` path, with one
printable component (spaces and Unicode are accepted), excluding `.`, `..` and
names beginning `.gbi`. Duplicate roots are rejected. An alias, missing or
inaccessible root is recorded as unavailable; DLM writes nothing into these roots.

```sh
lustre-dlm-usage --root /mnt/lustre/users/OWNER \
    --additional-root '/mnt/lustre/projects/Project alpha' \
    --additional-root /mnt/lustre/shared/team \
    --inventory-dir "$TMPDIR/owner-inventory" \
    --legacy-inventory-dir /mnt/lustre/users/OWNER/.gbi/inventory \
    --output /mnt/lustre/users/OWNER/.gbi/usage.sqlite3 \
    --nightly-run-id "$NIGHTLY_RUN_ID" --stage-records
```

Additional roots require the nightly run UUID, a Slurm job and the existing
records prolog. `--inventory-dir` must always be a private job-local directory
beneath `TMPDIR`, outside the personal root. Combined raw data, SQLite and the
combined manifest remain job-local or sealed; they never enter the legacy
personal files. Without additional roots, the existing single-root CLI, report
schema and failure behaviour are unchanged.

Optionally pass `--legacy-inventory-dir` when the established personal location
is safe and writable. Both this path and `--output` must stay beneath the
canonical personal root, without symlink aliases. The existing personal-only
builder reuses the captured personal raw stream, with no second scan. It creates
a fresh SQLite database, personal raw inventory and personal `latest.json`
under the existing legacy lock. No mapped path enters these files, including
unused SQLite pages. Omit the option to retain every old personal file. Absent
or unusable personal input also retains the old files.

The combined SQLite retains the personal `directories` table and FSS accounting.
It adds `lifecycle_roots(root_path, snapshot_at, status)` and a `root_path` column
to `lifecycle_files`, matching the combined report contract. Each root has its
own scan-start timestamp and `complete`, `partial` or `unavailable` coverage;
unavailable timestamps are null. Lifecycle rows for mapped roots keep their
actual contributor UID/GID, including files owned by other users. Existing age,
file-type and exclusion rules still apply. SQLite schema/lifecycle versions
remain 1; raw stat inventory schema remains 2. The raw JSONL combines the
validated, completed root streams without changing their stat fields.

A denied directory makes its root partial. A failed scan or malformed stream
discards that root's staged rows and raw bytes; other roots continue. Readers
must use complete per-root coverage. Global usage metadata still describes
personal Lustre: when unavailable, `status=unavailable`, no personal counts are
invented, and the old personal file is retained. Fresh UID-bound `--fss-usage`
or the existing dated `--fss-carry-forward` observation remains in the sealed
report even then. A local legacy publication failure does not prevent staging.

The manifest keeps `root` as the configured personal root and adds
`records_roots: [{root, snapshot_at, status}, ...]`. `report_status` describes
personal coverage; `legacy_report_status` is `published`, `retained` or `failed`.
`records_stage_status`, run ID and report schema fields keep their existing
meanings. `report` names the staged database only when staging succeeds. The
same two closed files and one unchanged v1 completion marker bind checksums to
the owner UID, Slurm job and nightly run. No available inventory means no staged
records. No module, deployment or access change is included in this source.

Run the synthetic mapped-root and publisher checks from the repository root:

```sh
UV_CACHE_DIR="${TMPDIR:-/tmp}/lustre-dlm-test-cache" PYTHONDONTWRITEBYTECODE=1 \
    uv run --no-project --python 3.14 --with pytest --with duckdb python -m pytest \
    -p no:cacheprovider -o addopts= tests/test_owner_roots.py tests/test_usage.py tests/test_run_usage.py
```

### Collection and sizing

- **Collection.** A lock in the owner's private inventory directory (0700)
  allows one run at a time. The scanner writes a temporary JSONL. After a
  successful scan, the runner renames the inventory and publishes the report.
- **Completion.** Only after publication succeeds does the runner replace
  `latest.json` and prune older inventories. The manifest records paths,
  timestamps, revision, report size and report totals. If the inventory
  directory sits inside the scanned root, the next scan counts it.
- **Sizing.** One owner with about 83 million entries needed 16 GiB and
  1.5 hours to publish. The production guidance is one node, 48 GiB and at
  least 12 hours. DuckDB's managed-memory budget defaults to 40% of
  `SLURM_MEM_PER_NODE` with a 512 MB floor, or 512 MB outside Slurm.
  `LUSTRE_DLM_DUCKDB_MEMORY` overrides it. Decoding and OS memory add overhead.

### Optional OCI FSS measurement

Pass `--fss-usage /path/to/owner.json` for a per-UID measurement of logical
data bytes, excluding snapshots. The JSON requires `owner_uid`, `used_bytes`
and `observed_at`. Optional fields are `files`, `limit_bytes` and `source`.
The publisher checks the UID, nonnegative counters, source label and a
timezone-aware observation time in the past or present.

If the lookup fails, pass `--fss-carry-forward`. When the previous report
contains an owner-matched measurement, the publisher keeps its original
values and observation time. `fss_lookup_failed_at` dates the failed lookup.

## Verification

The end-to-end tests use real NSM and qpipe processes with a local stand-in
for Slurm. Run them after the setup command with the `usage` extra above.

```sh
.venv/bin/python -m unittest tests.test_scan_end_to_end -v
```

To include the GBI reader contract, point Python at its library.

```sh
PYTHONPATH=/path/to/GBI-Compute-Software-Modules/gbi/src/lib \
    .venv/bin/python -m unittest discover -s tests -v
```
