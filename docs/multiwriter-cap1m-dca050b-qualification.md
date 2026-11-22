# dca050b cap1m run: qualified namespace-cap evidence

Machine-readable qualification:
[multiwriter-cap1m-dca050b-qualification.json](multiwriter-cap1m-dca050b-qualification.json).

This note fixes the interpretation of the dedicated `cap1m` run built from
`dca050b`. The run completed successfully and proves a real three-voter Meta /
three-Data RF3 metadata namespace at exactly 1,000,000 regular files, followed
by 1M lookup, stat and list reads. It is **not** the new list-sidecar proof and
is **not** a clean peak-performance benchmark.

## Artifact identity

| Item | Value |
|---|---|
| Source commit | `dca050bfbf879c5a45f38af9dd3c33eca5c5402f` (`dca050b`) |
| Original source worktree | `/data1/cpfs-mw-evidence-dca050b-6f82NH/src` |
| Profile | `cap1m` |
| Binary | `/data1/cpfs-mw-evidence-dca050b-6f82NH/src/bin/compactfs` |
| Binary SHA-256 | `e6334e5dc9ecfca4757735bb76297a348840c41dc7ec2ab30476e0108b131db2` |
| Client SHA-256 | `848165086708ae4198d9eee4eddf400f314b840cc9c5fb2f75ed8d89f513b8be` |
| Tracked harness SHA-256 | `99d36e8a0137b91781ad3ac6e7596b7f2d4f0b71dce085e4ebaf0308a9ea9e5a` |
| Started UTC | `2026-11-22T15:18:53Z` |
| Finished UTC | `2026-11-22T16:12:49Z` |
| Original report | `/data1/cpfs-mw-evidence-dca050b-6f82NH/cap1m/report.json` |
| Report bytes / SHA-256 | `61394` / `a59e86ecc61d15fb0e58a3acd3a6d2723ec07247a7a5d423f2396a99a02358fa` |
| Original summary | `/data1/cpfs-mw-evidence-dca050b-6f82NH/cap1m/summary.json` |
| Summary bytes / SHA-256 | `45447` / `630aec400b47fcb11f384645a9fe0a29311d56e713e778ac5060d1db6121962c` |
| Original artifact manifest | `/data1/cpfs-mw-evidence-dca050b-6f82NH/cap1m/summary.json.artifacts.json` |
| Manifest bytes / SHA-256 | `405` / `08f97fe6bb19c3ea8b26b9caeb84c9672b91bce6203f12c7fc8773ef301729ec` |
| User-verified archive | `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/dca050b-cap1m-20261123/` |
| Archived evidence | `.../cpfs-mw-evidence-dca050b-6f82NH/cap1m/` |
| Archived raw workdir | `.../cpfs-multiwriter-benchmark-szy21c6g/` |

The original report, summary and manifest remain under `/data1`. Their hashes
also match the independently archived copies. Paths embedded in the JSON and
manifest are the original `/data1` paths and must not be rewritten when citing
the archive.

The runner command was the following; the recorded argv includes the original
absolute paths:

```bash
python3 scripts/benchmark-multiwriter.py \
  --profile cap1m \
  --source-root /data1/cpfs-mw-evidence-dca050b-6f82NH/src \
  --binary /data1/cpfs-mw-evidence-dca050b-6f82NH/src/bin/compactfs \
  --build-binary \
  --work-root /data1 \
  --min-free-gib 60 \
  --report /data1/cpfs-mw-evidence-dca050b-6f82NH/cap1m/report.json \
  --summary-report /data1/cpfs-mw-evidence-dca050b-6f82NH/cap1m/summary.json
```

The product binary was built from a clean `dca050b` worktree with
`CGO_ENABLED=0 GOWORK=off go build -trimpath`. The run started one owned
Gateway, one independent Auth process, three Meta Raft voters (weights
120/100/80) and three independent Local Data processes configured for RF3.
All listeners were dynamic loopback ports. The metadata engine was bbolt, the
codec was raw, writeback was disabled, the server sync mode was `backend`, and
the benchmark used Gateway proxy routing.

## Strict object and operation domains

The report says `success=true` and `error=null`. Every seed, lookup, stat and
list stage has an empty error list and zero failures. The strict cap domains
observed at the end were:

| Domain | Observed |
|---|---:|
| Live / high-water regular files | 1,000,000 / 1,000,000 |
| Live / high-water benchmark-created directories | 0 / 0 |
| Live / high-water namespace entries | 1,000,000 / 1,000,000 |
| Maximum measured operations in one stage | 1,000,000 |
| Maximum requested operations in one stage | 1,000,000 |
| Cumulative measured operations across stages | 3,000,032 |
| Cumulative setup-only operations | 1,000,000 |

The 1M cap is enforced independently per named domain. The cumulative
3,000,032 operations across four measured stages are reported for context and
are not claimed to be a cumulative operation cap. The report observed 192
physical backend object files and 100,685,280 apparent backend bytes at its
final checkpoint; physical RF3 object files are diagnostic and were not capped
at 1M. The volume root inode is not counted as a benchmark-created namespace
entry.

The empirical matrix was exactly:

| Stage | Operations | Concurrency | Observed throughput | P50 / P95 / P99 |
|---|---:|---:|---:|---:|
| Flat metadata seed | 1,000,000 | 32 | 421.719 ops/s | 73,739 / 99,243 / 128,382 us |
| Lookup | 1,000,000 | 32 | 3,679.656 ops/s | 8,688 / 9,784 / 10,382 us |
| Stat | 1,000,000 | 32 | 1,833.099 ops/s | 17,374 / 19,566 / 20,763 us |
| List | 1,000,000 entries | 1 | 69,584.984 entries/s | 3,635 / 4,259 / 4,431 us per directory page |

The seed was setup-only, not timed Create-matrix evidence. This profile did not
run timed 1M create/delete/rename, open at 1M, data read/write/append/CAS,
snapshot creation, RAID/EC, SIGKILL/power-loss recovery or cross-host scaling.
No result from those omitted actions is inferred from this run.

The earlier 32-MiB same-inode, disjoint-range correctness check in the same
runner also completed with zero errors and a third-process full-payload
SHA-256 check. It is not a data-performance result.

## List semantics: old client, not the new sidecar proof

`dca050b` used the old list implementation. Its stage check was named
`list_exact_identity_and_uniqueness=true`, but the implementation actually
validated the expected benchmark name/index set, complete count and duplicate
name/index detection; it did not inspect inode identity or inode uniqueness.
It reported `list_expected_entries=1,000,000`,
`list_unique_entries=1,000,000` with no error. The list stage actually ran at
c=1, so there was only one worker.

However, this old client did not write the new per-worker, strictly sorted
uint64 inode sidecars, and the report has no
`list_unique_inodes_per_worker_sum`, `list_global_unique_inodes`,
`list_global_inode_uniqueness_verified` or sidecar SHA-256. Therefore this run
is qualified as exact-name/completeness evidence, not inode-identity evidence.
It must not be cited as independently verified per-worker or global inode
identity/uniqueness. The later runner commit
`49330dc` adds sidecar merging that can reject cross-worker inode aliases; a
fresh cap1m run from that code is still required for sidecar-qualified evidence.

## Performance qualification

This was a shared-host, single-host multi-process run over loopback TCP. It was
not an exclusive machine and did not have a clean performance window: other
unrelated host workloads and benchmark history were present, and CPU, memory,
network and page cache were not partitioned between writers and servers. The
report recorded a start load average of `2.01 2.52 3.51`. Its numbers are real
observations from this run and timestamp, not clean peak throughput, a
cross-physical-machine result, or a comparison against an older single-writer
binary. Single-writer comparison must come from the same current commit and
cluster configuration.

RAID/EC, physical power loss, torn writes, SIGKILL recovery and cross-host
network behavior remain unproven. The runner's process cleanup reports all
owned processes exited (`still_running_owned=[]`), but that does not establish
crash durability.
