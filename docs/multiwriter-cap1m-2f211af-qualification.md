# 2f211af cap1m run: strict namespace cap and inode-sidecar evidence

Machine-readable qualification:
[multiwriter-cap1m-2f211af-qualification.json](multiwriter-cap1m-2f211af-qualification.json).
The original report, summary, manifest, sidecar and full raw work directory
remain outside Git under `/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC`.

This note qualifies a single successful `cap1m` run built from clean source
`2f211af4db1d28002d627e0ffcf9f056860cae09`. It proves a real three-voter Meta
and three-Data RF3 namespace at exactly 1,000,000 regular files, zero
benchmark-created directories, followed by 1M lookup, stat and list reads. The
list cell used one worker and its inode sidecar independently proves one global
set of 1M unique, nonzero, strictly ordered inodes.

The measurement is bound to `2f211af`, which was the source HEAD when the run
started. It is **not** a performance or namespace-cap result for the later
code baseline `07a2a72`, a clean peak, a cross-physical-host result, or a
single-writer comparison. This documentation-only commit does not make the
measured binary current HEAD.

## Artifact identity

| Item | Value |
|---|---|
| Source commit | `2f211af4db1d28002d627e0ffcf9f056860cae09` |
| Source worktree | `/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/src` |
| Source state | clean |
| Profile | `cap1m` |
| Started / finished UTC | `2026-11-22T16:31:45Z` / `2026-11-22T17:22:33Z` |
| Elapsed | `3,048 s` (`50m48s`) |
| Runner exit / result | `0` / `success=true`, `error=null` |
| Product binary SHA-256 | `fe4f0afaa28ca980e4faa7aa9a0ec95f228224fd7f53f912bb02ae1d0ef5ad50` |
| Client binary SHA-256 | `9047ffb5f1fd2fee236a00be8493e74d8ce2e9f7a0962a83ea704201fdbaa2d4` |
| Harness SHA-256 | `63fcb37cfc5946eda95d8af2bf9194a29ab58ec05ad13541e19fbf9d528cb1e3` |
| Report bytes / SHA-256 | `69,587` / `77070b55512281112a55bbfc378f34cb32497f4da56568090596b22209f72e4c` |
| Summary bytes / SHA-256 | `52,041` / `b9bca698ec39d2c99bb321b6d6e9c777ae2877608844ede7e8e609c2f8681280` |
| Manifest bytes / SHA-256 | `423` / `37a5b279f51774236a6663b33e69e8a9b826f5bf6427bd93d7f4d8dc4c0f30a2` |
| External qualification bytes / SHA-256 | `7,257` / `d58825ed05f2765bda2de310ca6086e83ba0dc440bff49b45156b0f01bd001d8` |
| List sidecar bytes / SHA-256 | `8,000,000` / `3e6c8adb95865e56d07129354b8e1fccf14d933575ef9f9a2297844022fce917` |

Evidence root and principal paths:

```text
/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/
  cap1m/report.json
  cap1m/summary.json
  cap1m/summary.json.artifacts.json
  cap1m/qualification.json
  work/cpfs-multiwriter-benchmark-7hc7vou0/
    results/list-n1000000-c1/worker-0.inodes.bin
```

The manifest embeds the final report/summary byte counts and SHA-256 values;
the cross-check passed. Report, summary, manifest and qualification have
distinct paths, and no large report or raw sidecar is copied into Git.

The actual runner command was:

```bash
/opt/miniconda3/bin/python3 \
  /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/src/scripts/benchmark-multiwriter.py \
  --profile cap1m \
  --source-root /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/src \
  --binary /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/src/bin/compactfs \
  --build-binary \
  --work-root /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/work \
  --report /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/cap1m/report.json \
  --summary-report /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC/cap1m/summary.json \
  --min-free-gib 60 --stage-timeout 7200 --max-total-hours 2
```

## Environment

The run used one shared physical host, `pve30.ihep.ac.cn`, over loopback TCP.
It started one Gateway, one independent Auth process, three Meta Raft voters
(weights 120/100/80) and three independent Data processes with replication
factor 3. Metadata used bbolt, the codec was raw, writeback was disabled, the
server sync mode was `backend`, and clients used Gateway proxy routing.

Dynamic ports were Gateway `34905`, Auth `55449`, Meta
`48099/48471/50931`, and Data `50379/39669/54267`. Data volumes used 1 MiB
chunks and 32 MiB / 64-slot volume objects. The host load average at start was
`8.37 8.78 7.21`; the work filesystem had `3,635,476,885,504` bytes free.
Although this runner did not start another benchmark concurrently, the host
was shared and not otherwise isolated for CPU, memory, network or page cache.

## Strict cap domains and results

All four measured stages reported zero failures and empty error lists. The
strict domains were independently capped in the report:

| Domain | Observed |
|---|---:|
| Live / high-water regular files | 1,000,000 / 1,000,000 |
| Live / high-water benchmark-created directories | 0 / 0 |
| Live / high-water namespace entries | 1,000,000 / 1,000,000 |
| Maximum measured operations in one stage | 1,000,000 |
| Maximum requested operations in one stage | 1,000,000 |
| Cumulative measured operations across stages | 3,000,032 |
| Cumulative setup-only operations | 1,000,000 |

The 1M cap is per named namespace domain and per-stage logical operation
records. The cumulative `3,000,032` operations are reported for context and
are not presented as a cumulative operation cap. The volume-root inode is not
counted as a benchmark-created entry.

| Stage | Operations | Concurrency | Throughput | P50 / P95 / P99 |
|---|---:|---:|---:|---:|
| Flat metadata seed | 1,000,000 | 32 | 456.403 ops/s | 70,876 / 75,214 / 91,686 us |
| Lookup | 1,000,000 | 32 | 3,711.776 ops/s | 8,517 / 9,592 / 10,382 us |
| Stat | 1,000,000 | 32 | 1,847.637 ops/s | 17,033 / 19,182 / 20,356 us |
| List | 1,000,000 entries | 1 | 72,842.890 entries/s | 3,494 / 3,708 / 4,014 us per directory page |

The seed was setup-only and is not timed Create-matrix evidence. The same
runner also completed its separate 32 MiB same-inode, disjoint-range
correctness check with two writers and a third-process SHA-256 verification;
that check is not a data-performance result.

## List and inode semantics

The list stage ran at `c=1`. Its sidecar contains exactly `1,000,000` uint64
inodes, ranging from `3` through `1000002`; an independent scan found zero
zero-valued entries, zero duplicates and zero out-of-order values. The report
therefore proves that this single list result contains one global inode set
with 1M distinct identities, not merely 1M names.

Because this cell used one worker, it does not itself exercise the merge of
multiple per-worker sidecars or detect cross-worker inode aliases. That merge
path was exercised separately by the `49330dc` c=2 smoke. No c>1 cap1m claim
is made here.

## Cleanup and residual-state check

The runner recorded 110 owned processes, including 8 startup processes and 100
writer processes. `still_running_owned=[]` and `cleanup_errors=null`. A
post-run check found no remaining runner PID, no listener on any benchmark
port, and no new owned `cpfs mount` process. One unrelated prior mount,
PID `3157507`, was present before this work and was not modified.

The three Meta `namespace.db` files ended at `318,840,832` bytes each. The
runner had exited, so they were no longer growing.

## Source ancestry and later commits

`2f211af` is an ancestor of HEAD `07a2a72`. The following later commits do not
retroactively change this report:

- `133eefe` changed Writer Lease clock ratcheting after the measured binary
  was built.
- `ae2048e` added host-wide interface counters to later benchmark runs. This
  report predates that field; namespace-cap measurement semantics were not
  replaced, but its missing network observation must not be backfilled.
- `73a79c1` added documentation and the acceptance matrix without changing the
  namespace-cap measurement path.
- `07a2a72` added a separate two-host Multi-Writer verifier mode. It did not
  execute in this cap1m run and does not turn this result into a cross-host or
  current-HEAD result.

A current-HEAD performance and namespace-cap claim requires a new clean
worktree build and run. This qualification must not be labelled as the
`07a2a72` or future-HEAD peak.

## Not proven

This run did not prove timed 1M create/delete/rename/open, the full data/CAS
matrix, snapshot creation at 1M, RAID/EC, SIGKILL or power-loss recovery,
torn-write behavior, cross-physical-host scaling, clean isolated peak
performance, a same-commit single-writer comparison, or a physical RF3
backend-object cap below 1M. The final checkpoint observed 192 backend object
files; this was a checkpoint observation, not a hard cap and not proof that
transient RF3 object counts stayed below that value.

## Verification commands

The following read-only checks were used for qualification:

```bash
sha256sum \
  cap1m/report.json cap1m/summary.json \
  cap1m/summary.json.artifacts.json cap1m/qualification.json \
  work/cpfs-multiwriter-benchmark-7hc7vou0/results/list-n1000000-c1/worker-0.inodes.bin

jq -e '
  .success == true and .error == null and
  (.stages | map(.errors | length) | add) == 0 and
  .object_limit.regular_files_live == 1000000 and
  .object_limit.directories_live == 0 and
  .object_limit.namespace_entries_live == 1000000
' cap1m/report.json

jq -e '
  .report.sha256 ==
    "77070b55512281112a55bbfc378f34cb32497f4da56568090596b22209f72e4c" and
  .summary.sha256 ==
    "b9bca698ec39d2c99bb321b6d6e9c777ae2877608844ede7e8e609c2f8681280"
' cap1m/summary.json.artifacts.json
```

The sidecar monotonicity and uniqueness check read the binary as native
little-endian `uint64` values and asserted 1M entries, nonzero values and
strict increase. No new workload was started for qualification.
