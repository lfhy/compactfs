# Publish-close adaptive coalescing A/B (2026-12-11)

## Scope

This record binds the opt-in adaptive server publish-close coalescer to one same-host, real-process write-path matrix at clean source HEAD `b2e5b1f6e55b8faf131bc1ce60be2b4a4c6cac35`. It compares the unchanged scalar lane (`off`) with `--publish-close-coalesce-auto` over two alternating pairs.

Auto mode is still disabled by default. A high-concurrency deployment may opt in only after validating its own client mix, tail-latency target, and failure model. This is a bounded diagnostic result, not formal performance qualification.

The implementation is in [publish_close_coalescer.go](../fs/cluster/files/publish_close_coalescer.go) and [server.go](../fs/cluster/files/server.go). Auto starts with no peer wait, keeps an isolated admitted caller on the legacy scalar lane without starting a collection timer, and enables its internal 5 ms scheduling window only when a second admitted final overlaps. It schedules the existing ordered K<=8 publication range; principal, session, handle, lease, fence, epoch/CAS, RF3 receipts, Sync, close, wire format, and volume format are unchanged.

## Environment and binary

- Host: `pve30.ihep.ac.cn`, Linux amd64, same-host loopback TCP.
- Topology per run: one Gateway, one independent Auth, three weighted Meta Raft voters, three independent RF3 Local Data processes, and independent writer processes.
- Workload: `CreateDataWriteClose`, 10,000 files per cell, 4 KiB raw payload, `c=1,8,32`, combined publication path, RF3, full readback.
- Source: clean `b2e5b1f6e55b8faf131bc1ce60be2b4a4c6cac35` (`0d26af75ebd6e318190b8d625f8cf5edf79543be` parent).
- Runner-built ELF SHA-256: `5f2d8a4237da41000b815aecd3f7b12cfc2c3695217f8710aee8dbcbbec8cddf`.
- Execution order: `off`, `auto`, `auto`, `off`; each run used a fresh cluster and a separate work root.
- Object accounting: 30,000 measured operations and 30,000 live/high-water namespace files per run. The per-stage logical-operation cap is 10,000; this is not a cumulative 1M operation claim.

Reports and roots:

| order | mode | root |
|---:|---|---|
| 1 | off | `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-yq0upx60` |
| 2 | auto | `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-nak5zrxp` |
| 3 | auto | `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-x1k15fdk` |
| 4 | off | `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-h5d3z7p0` |

Each report records `environment.git_status_clean=true`, `success=true`, no error, and cleanup with no owned process left running.

## Raw measurements

Each cell is one run of 10,000 successful operations. Values below come from the four reports' `stages`, not from the historical reports' stale `not_run` prose. A later benchmark-report fix derives that prose from the validated matrix; the raw stage data was not altered.

| mode/run | c | wall s | stage ops/s | global ops/s | p50 us | p99 us |
|---|---:|---:|---:|---:|---:|---:|
| off 1 | 1 | 135.440 | 73.834 | 104.730 | 9,404 | 12,909 |
| auto 1 | 1 | 131.362 | 76.126 | 107.611 | 9,219 | 12,909 |
| auto 2 | 1 | 128.008 | 78.120 | 111.041 | 8,861 | 12,165 |
| off 2 | 1 | 135.327 | 73.895 | 104.826 | 9,039 | 17,374 |
| off 1 | 8 | 79.803 | 125.309 | 154.600 | 50,617 | 95,390 |
| auto 1 | 8 | 62.079 | 161.085 | 213.131 | 34,745 | 73,739 |
| auto 2 | 8 | 61.779 | 161.866 | 213.177 | 34,745 | 72,294 |
| off 2 | 8 | 76.539 | 130.653 | 162.543 | 47,698 | 88,125 |
| off 1 | 32 | 75.800 | 131.927 | 155.783 | 187,028 | 503,401 |
| auto 1 | 32 | 58.154 | 171.958 | 216.117 | 138,965 | 421,224 |
| auto 2 | 32 | 52.660 | 189.896 | 245.305 | 133,568 | 198,475 |
| off 2 | 32 | 73.197 | 136.617 | 162.505 | 179,765 | 455,946 |

`stage_ops_per_second` uses the global first-start/last-finish window divided by all 10,000 operations. `ops_per_second` is the report's separate operation-latency rate. Wall time also includes process/setup and readback tails. The report's per-cell latency histograms are sparse approximations, so small p50/p99 differences should not be treated as deterministic constants.

## Paired median estimates

With two observations per mode and cell, the paired "median" is the mean of the two observed values. These are descriptive estimates, not a confidence interval or formal statistical result.

| cell | wall off -> auto | stage ops/s off -> auto | p50 off -> auto | p99 off -> auto |
|---|---:|---:|---:|---:|
| c=1 | 135.383 -> 129.685 s (-4.21%) | 73.865 -> 77.123 (+4.41%) | 9,221.5 -> 9,040.0 us (-1.97%) | 15,141.5 -> 12,537.0 us (-17.20%) |
| c=8 | 78.171 -> 61.929 s (-20.78%) | 127.981 -> 161.476 (+26.17%) | 49,157.5 -> 34,745.0 us (-29.32%) | 91,757.5 -> 73,016.5 us (-20.42%) |
| c=32 | 74.498 -> 55.407 s (-25.63%) | 134.272 -> 180.927 (+34.75%) | 183,396.5 -> 136,266.5 us (-25.70%) | 479,673.5 -> 309,849.5 us (-35.40%) |

The c=1 observations show no repeatable wall-time regression in this matrix and a modest improvement. The p99 result is affected by the two off tails (12,909 and 17,374 us), so it is not strong evidence by itself. At c=8 and c=32, both wall time and stage throughput improve, with lower p50 and p99 tails.

## Integrity and failure checks

All 12 stage cells report:

- `success=true`;
- `failures=0`;
- `requested=10,000`, `successes=10,000`, `verified_operations=10,000`;
- `whole_file_close.paths.combined=10,000`;
- `whole_file_close.outcomes.durable_closed=10,000`;
- `full_readback=true`;
- no cleanup process left running and no benchmark startup/port error.

The RF3 verifier in each report checked a 60,000-path content checkpoint across the three Data roots, including raw object SHA-256 correlation. Its own report marks this as a spot check, not a per-success RF3 receipt proof: later writes are covered by the stage's full-readback result, not by a one-to-one backend receipt transcript. The runner did not run RAID/EC layouts, crash injection, or power loss in this profile.

## Decision

Keep `PublishCloseCoalesceAuto` default `false`. The evidence supports recommending the opt-in for high-concurrency server workloads where multiple independent clients overlap scalar `direct.publish_commit_close` calls; it does not justify silently changing the default for FUSE/Afero, cross-client, long-tail, cross-host, or production deployments that have not run their own qualification.

Still open before any production-default decision:

- adaptive-auto K=8 native SIGKILL crash-prefix at every existing crash cut;
- cross-Client/FUSE and mixed-size/mixed-session matrices;
- repeated high-concurrency runs with c>=32 and sustained hour-scale tail/latency measurements;
- cross-host, physical power loss, torn writes, 24 h retention, and formal performance qualification.

## Reproduction

The retained reports were produced with the writepath profile and the auto option, for example:

```bash
python3 scripts/benchmark-multiwriter.py \
  --profile writepath \
  --writepath-files 10000 \
  --writepath-writers 1,8,32 \
  --meta-publish-close-coalesce-auto
```

The four retained runs alternate `off`, `auto`, `auto`, `off` and use a fresh cluster/work root per run. The exact runner and binary hashes are recorded in each `report.json`; do not re-label these results as cross-host, power-loss, or formal performance evidence.

