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

The head requests up to three CPUs, capped by the first node's allocation and
`SLURM_CPUS_PER_TASK` when set. An unset per-task value keeps the node-based cap;
an invalid or nonpositive value is rejected before either Slurm step starts.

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
| A nested directory in a verified partial personal capture has code 1 (`EPERM`) and full stat metadata | `partial` with the same accounting as code 13. Other inputs still reject code 1. |
| Another failed row, missing size, invalid path, invalid timestamp, or changing input | Publication fails. Readers keep the previous report. |

### How publication works

1. DuckDB selects the root and paths below its slash boundary. It checks
   row validity, unreadable counts and byte totals in one pass, then groups
   entries by immediate parent in temporary Parquet.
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
destination. The expected fingerprint reuses each emitted JSONL row's encoded
bytes; the Parquet readback independently decodes and encodes every row.
A later report-publication failure removes both new files and
retains the previous pair, manifest and report.

This single-root mode only converts formats: a per-root file can contain mixed
UIDs and is not labelled as a completed per-UID schema-3 manifest. The existing Slurm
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

### Actual-UID partitions from completed root captures

The separate, explicit no-scan mode connects captured roots to the same
converter. It requires both `--root-captures` and `--parquet`; ordinary usage
calls keep their existing behavior. The input is a private service-owned plan
and already verified, private local copies of source metadata. This command
does not read the described Lustre paths, change credentials, run a scanner,
publish SQLite, install user files or acknowledge/delete any source capture.

```sh
python pipelines/run_usage.py --root-captures /private/job/captures.json \
    --parquet --inventory-dir /private/job/partitioned
```

The output directory must not exist; its parent must already be canonical,
caller-owned and private (0700). Source files must be canonical private regular
files owned by the caller, without symlinks or additional hard links. The API
for the protected producer adapter is
`pipelines.uid_inventory.write_uid_pairs(plan, directory)`.

The input JSON object has this private contract:

| Field | Meaning |
|---|---|
| `schema_version`, `record_type` | `1`, `"lustre-root-captures"`; distinct from published inventory schema 3. |
| `nightly_run_id`, `job_id`, `execution_uid` | Canonical run UUID, positive partition job ID and current calling UID. These are provenance, not proof of authorization. |
| `expected_roots` | Every canonical absolute root; duplicate or nested roots are rejected. |
| `recipients` | Objects with numeric `uid`, `owner` and `root` (publication root in the expected plan). No automatic UID/name lookup or directory-owner attribution. |
| `roots` | Exactly one object for every expected root, with the fields below. |

Each root has `root`, `status`, `snapshot_at`, `scan_run_id`, `job_id`,
`execution_uid`, `root_identity` and `inventory`. A captured root is `complete`
or `partial`, with a timezone-bearing snapshot, canonical scan UUID and job/
execution identity. `root_identity` is the captured filesystem
`{"device": <st_dev>, "inode": <st_ino>}`; repeated identities are rejected,
including aliases at different root paths. `inventory` is
`{"path": <absolute local JSONL>, "bytes": <length>, "sha256": <base64 SHA256>}`.
An unattempted `unavailable` root has all six provenance/capture fields null.
The protected capture writer must derive these values from the verified scan;
a user-supplied plan cannot establish complete coverage or cross-owner access.

Partitioning streams each raw capture once, checks its pinned bytes and hash
and verifies that the file did not change. It preserves a byte-identical copy
under private `captures/`. Known recipient UIDs receive only rows with their
exact integer `st_uid`, valid in-root paths and matching `source_root`; the
directory UID/GID never decides attribution. Duplicates and known-UID error
rows remain in their owner's pair. Missing/invalid UIDs, malformed JSON,
ambiguous paths and conflicting source roots stay in service-only raw evidence
and downgrade that root to `partial`. Root/service/unknown UIDs outside the
explicit recipient catalogue remain in raw evidence without making otherwise
complete roots partial. Any scanner error does make its root partial. Other
complete roots remain usable. No age/type/size policy filters are applied.

At most 16 partition files stay open. Partitions use node-local temporary
scratch and each UID converts sequentially under the existing DuckDB memory
cap. Every recipient gets one pair, including typed empty pairs. Source JSONL
bytes remain intact; enriched per-UID JSONL and Parquet retain equal logical
rows and exact metadata through the existing converter's parity check.

The returned `complete.json` has `schema_version: 1`,
`record_type: "lustre-uid-inventory"`, `inventory_schema_version: 3`, the run/job/
execution identity, expected roots, effective coverage and per-recipient
checksummed pair descriptors. Every captured root retains its declared and
effective status, scan provenance, root identity, original capture reference,
preserved raw reference and record/error counts. Its stable `capture_id` is
SHA256 hex of the original root descriptor with only `bytes` and base64
`sha256` in `inventory` (local source pathname excluded). Hash the declared
status, before any downgrade, as sorted-key compact ASCII JSON plus one newline,
using the same encoding as `pipelines.inventory._encode`. The completion marker
appears only after all pairs pass; failures remove this attempt's output and
scratch, leaving all inputs and previous snapshots untouched. An existing
output directory is never reused or removed.

This is a **private producer manifest, not the protected seal or `latest.json`**.
The platform adapter still must establish the job/run/execution and recipient
authorization independently, verify the pinned captures and result bytes,
enforce scan freshness, project root coverage into the published v3 manifest,
and perform verified Object Storage history publication before local retention
cleanup. Raw service evidence must not be exposed through a user's pair route.
The producer's `coverage_status` describes scan completeness, not freshness.
Whole-root capture orchestration and crash/restart reconciliation of abandoned
batch directories belong to that maintained adapter; this opt-in path does not
enable nightly production automatically.

Run its focused checks alongside the existing compatibility tests:

```sh
UV_CACHE_DIR="${TMPDIR:-/tmp}/lustre-dlm-test-cache" PYTHONDONTWRITEBYTECODE=1 \
    uv run --no-project --python 3.14 --with pytest --with duckdb python -m pytest \
    -p no:cacheprovider -o addopts= tests/test_uid_inventory.py tests/test_inventory.py \
    tests/test_run_usage.py tests/test_usage.py tests/test_owner_roots.py
```

### Refresh usage from the same completed owner capture

The explicit Python helper `pipelines.usage_capture.publish_captured_usage`
feeds a completed personal-root capture into the existing SQLite usage writer.
This preserves the directory view used by `gbi data usage`, including visible
entries owned by collaborators and partial coverage for inaccessible folders.
If opening a nested directory returned `EPERM` after a successful stat, the
helper keeps the original error in the capture and counts the directory once.
The denied entry cannot become a lifecycle file. An `EPERM` at the root or
without full metadata, or a mismatch with the recorded coverage, leaves the
previous report in place.
The normal scan runner and UID-pair publisher have separate invocation paths.

```python
from pipelines.usage_capture import publish_captured_usage

completion = publish_captured_usage(
    verified_personal_capture,
    nightly_run_id=verified_nightly_run_id,
    revision=verified_source_revision,
    fss_usage=owner_fss_measurement_path,
)
```

`verified_personal_capture` uses one `ROOT_FIELDS` descriptor from the capture
contract above. It contains `root`, `status`, `snapshot_at`, `scan_run_id`,
`job_id`, `execution_uid`, `root_identity` and the pinned `inventory`
`{path, bytes, sha256}`. The JSONL input must be a canonical, private regular
file owned by the caller. The root must identify the same caller-owned directory
by device and inode. Its rows must include exactly one root directory and stay
beneath that root, retaining the complete owner-visible population across UIDs.
The snapshot can be complete or partial, with full stat fields for the existing
lifecycle table. SHA-256 descriptions use base64.

The protected coordinator attests that the original completed job observed the
root under the recipient's actual UID, GID and supplementary groups, and applies
its scan-freshness policy before calling this helper. A descriptor supplied by
an owner or a service's UID-filtered inventory does not establish that authority.
The helper checks the real/effective caller UID, pinned source bytes, current
root identity, original snapshot and coverage. It rejects a snapshot older than
the currently published owner report and rechecks capture/root identity before
SQLite replacement.

The return value is the Path to `<root>/.gbi/inventory/usage-latest.json`.
The helper writes schema 1 at `<root>/.gbi/usage.sqlite3`. Both the report and
completion retain the original snapshot and original private capture path.
The existing collection lock serializes publication, and the current v3 pointer
is validated before conversion. Regression tests cover byte preservation of
that pointer, its pair and the input capture. Conversion failures preserve the
previous report and completion.

For FSS, pass the existing per-UID measurement through `fss_usage`, or set
`fss_carry_forward=True` after a failed/conflicting lookup. Carry-forward retains
the previous observation date and adds its lookup-failure date. Omitting both
options retains the existing successful-no-counter behavior. The caller reports
usage completion independently of the UID-pair delivery outcome.

Run the focused synthetic checks with the existing test environment:

```sh
UV_CACHE_DIR="${TMPDIR:-/tmp}/lustre-dlm-test-cache" PYTHONDONTWRITEBYTECODE=1 \
    uv run --no-project --python 3.14 --with pytest --with 'duckdb==1.5.6' python -m pytest \
    -p no:cacheprovider -o addopts= tests/test_usage_capture.py \
    tests/test_usage.py tests/test_owner_roots.py tests/test_uid_inventory.py \
    tests/test_run_usage.py tests/test_publish_inventory.py
```

### Owner-local pair publication from verified history

`pipelines/publish_inventory.py` installs one completed schema-3 pair as its
actual recipient UID. It does not scan, change identity, grant access, convert
the files again or alter the existing usage report. It does not enable the
normal collector's `--parquet` switch.

The protected caller supplies the exact history receipt and its verified
`{key, bytes, sha256}` reference from the existing Object Storage writer.
`sha256` is base64. The receipt must bind this UID/run, root, manifest
commitment and both immutable object descriptions. This local primitive does
not contact Object Storage: locally inventing a matching checksum does not
establish durable history. Delivery of these verified inputs into the owner's
private execution context remains the service adapter's responsibility.

From the reviewed DLM checkout, with its existing usage environment:

```sh
python -m pipelines.publish_inventory \
    --root /mnt/lustre/users/OWNER \
    --receipt /private/job/receipt.json \
    --receipt-reference /private/job/verified-receipt-reference.json \
    --inventory /private/job/inventory.jsonl \
    --parquet /private/job/inventory.parquet
```

This first-publication form requires no existing `latest.json`. For replacement,
pass `--previous-sha256` with the lowercase hexadecimal SHA-256 of the observed
current pointer. The Python entrypoint is
`publish_latest(root, receipt_path, receipt_reference, jsonl, parquet,
previous_sha256=...)`. All file inputs must be canonical, caller-owned, private
regular files without symlinks or additional hard links. The recipient must
match both the real and effective calling UID; this API cannot publish another
user's pair. A normal legacy `run_usage` pointer can make the same one-way
transition under that exact digest and collection lock. Its genuine field set,
40-character revision, matching root/report timestamps and nondecreasing
snapshot are required. That older format has no UID field: the caller-owned
root, private pointer/directory and private single-link dated JSONL in that
directory provide the ownership binding. An optional legacy Parquet file must
have the same stem. The old files remain untouched; their rows are never
promoted into the new pair. Malformed, foreign or newer pointers are refused.

Under the existing `.collection.lock`, the publisher verifies each file's
checksum and size while copying it once into private staging. In the same
JSONL pass it checks every row's actual `st_uid` and the full row count. JSONL
rows are bounded to 1 MiB; larger records fail explicitly. The protected
producer's verified JSONL/Parquet equivalence is retained through the exact
file checksums, without a second full Parquet scan. Both files finish and reach
disk before their deterministic dated/run-specific names are installed.
One atomic `latest.json` replacement then exposes the pair; files and manifest
are `0600` inside the private `0700` inventory directory.

The local v3 manifest retains the source metadata and coverage, uses absolute
same-directory `inventory`/`parquet` paths with matching stems, and adds the
exact history `receipt` reference. This matches the existing login reader's
path and permission checks. A stale observed pointer, older snapshot, conflicting
completed file or concurrent collector fails closed. An exact retry verifies
and reuses completed files without rereading the source pair, including a retry
after the atomic pointer already switched.

Both ordinary usage collection and the mapped-root personal usage writer
inspect the current pointer under the same collection lock. Once this
publisher's v3 pointer is present, they preserve it and both paired files,
continue updating the ordinary SQLite report, and write their unchanged usage
completion payload to one stable `usage-latest.json` instead. A malformed or
foreign v3 pointer prevents that personal replacement. The preservation check
validates the manifest commitment, UID/root/receipt binding, canonical pair
paths and private file identities without hashing the large pair again; it
does not establish new history verification or authorize cleanup. Existing
unpaired JSONL pruning and the default-off Parquet switch are unchanged.

The `lustre-dlm-usage` CLI writes its actual completion pathname to stdout;
the nested SQLite publisher writes its diagnostic pathname to stderr. Callers
must use that returned pathname, which is `latest.json` before v3 adoption and
`usage-latest.json` afterwards. A callback hardcoded to read `latest.json`
must be updated with the same release. Mapped collection still returns its
job-local combined completion manifest; only the personal usage pointer uses
the stable bridge. No legacy report fields are added to the v3 pointer.

**Retirement is separate.** Publication never removes the previous completed
pair, legacy inventory, usage SQLite or researcher data. Its own temporary
staging is removed on ordinary exit. Abrupt process death can leave staging or
an unreferenced completed file; retry keeps the current pointer usable and can
finish the same verified pair, but does not guess which abandoned files to
remove. The protected integration must supply verified history and coordinate
readers before invoking the separate retirement helper below. Failed/staging
output cleanup and legacy usage compatibility remain separate integration work.
The source alone does not establish latest-only local retention or enable
nightly production.

The opt-in Python API retires one explicitly selected prior v3 pair:

```python
from pipelines.publish_inventory import retire_verified

result = retire_verified(
    root, historical_receipt_path, verified_historical_receipt_reference,
    current_sha256=observed_latest_sha256,
)
```

The trusted service caller must independently verify the historical Object
Storage receipt and both referenced objects before providing its exact
`{"key", "bytes", "sha256"}` reference. A digest calculated from an arbitrary
local receipt does not establish that trust. The helper has no credentials or
network access. The existing publication CLI and writers never invoke it.

It requires the lowercase hexadecimal SHA-256 of the observed current
`latest.json`, the actual owner UID, a valid current v3 manifest and an existing
private current pair. It derives the prior pair's exact dated paths from the
verified receipt's snapshot and run, never from supplied local artifact paths.
The prior run must differ and its timestamp must be strictly older; equal-time
snapshots are refused because their order is ambiguous. Missing, malformed,
foreign or stale current pointers fail before any removal.

Under the same nonblocking exclusive `.collection.lock`, both surviving prior
files must pass their own receipt size/checksum checks before either is removed.
JSONL rows must also match the UID and count. Canonical paths, private ownership,
single-link regular files, the current pointer and file identities are checked
again before unlink. A partial failure leaves the remaining file for a verified
retry, and completed unlinks are followed by directory fsync. The result is
`{"removed": [absolute_paths], "absent": [absolute_paths]}`. Exact repeats may
report both paths absent without touching another file.

The caller owns active-reader coordination. The helper honours shared locks on
`.collection.lock`, but does not make existing readers acquire them. It does
not enumerate directories, clean unknown/staging files, migrate legacy
inventories, alter CLI plans or update the current manifest or usage report.

Run the local publication and compatibility tests with scratch outside the
checkout:

```sh
PYTHONDONTWRITEBYTECODE=1 python -m pytest -p no:cacheprovider -o addopts= \
    --basetemp="${TMPDIR:-/tmp}/lustre-local-publication-tests" \
    tests/test_publish_inventory.py tests/test_uid_inventory.py \
    tests/test_inventory.py tests/test_run_usage.py tests/test_usage.py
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
