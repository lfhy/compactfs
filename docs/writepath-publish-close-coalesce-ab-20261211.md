# Publish-close coalescing same-host A/B (2026-12-11)

## Scope

This is a bounded diagnostic comparison of the opt-in server-side
publish-close scheduler introduced at commit `16bfd2c3`.

All runs used the same source commit and runner-built product ELF
(`d99827b3bf0b2adb1dfdf699d4b461f0adb4617aa5b6113e2e41b0b31c401c55`):

- three independent weighted Meta Raft voters;
- three independent RF3 Data processes using real Local directories;
- raw codec, 4 KiB files, 10,000 files per cell;
- one independent SDK process per writer;
- strict metadata reads and backend-sync confirmation;
- full readback after every cell;
- fresh cluster and fresh work root for every invocation.

The host is a single machine and all traffic is loopback. This is not a formal
performance qualification and does not cover cross-host behavior, physical power
loss, 24-hour retention, FUSE/Afero/NBD, or a crash-prefix matrix.

## c=8 results

| Window | Run | Wall | Report ops/s | p50 | p99 |
|---|---:|---:|---:|---:|---:|
| 0 (legacy) | 1 | 77.424 s | 160.894 | 47.698 ms | 89.888 ms |
| 3 ms | 1 | 61.921 s | 213.483 | 36.872 ms | 54.790 ms |
| 3 ms | 2 | 62.035 s | 212.278 | 36.872 ms | 53.715 ms |
| 0 (legacy) | 2 | 76.888 s | 162.227 | 47.698 ms | 88.125 ms |
| 1 ms | 1 | 67.142 s | 194.660 | 41.524 ms | 57.003 ms |
| 5 ms | 1 | 59.966 s | 223.100 | 34.745 ms | 53.715 ms |

Using wall time, the two 3 ms runs were 25.2% and 24.0% faster than their
neighbor off runs. The 5 ms run was 28.7% faster than the median off wall time;
the 1 ms run was 15.0% faster. All reported cells completed 10,000/10,000
operations with zero failures and full readback.

## c=1 boundary

| Window | Wall | Report ops/s | p50 | p99 |
|---|---:|---:|---:|---:|
| 0 (legacy) | 130.224 s | 109.688 | 9.039 ms | 12.656 ms |
| 5 ms | 179.989 s | 70.302 | 14.253 ms | 17.374 ms |

A lone writer pays the entire collection window because no peer arrives. The
5 ms configuration is therefore unacceptable as a default and must not be
enabled for sparse workloads. The option remains default-off.

## Correctness observations

Every report has `success=true`, `failures=0`, and `full_readback=true`. The
runner's checkpoint also correlated 20,000 new backend object paths and SHA-256
digests across the three Data roots. That is a spot-check of the explicit
checkpoint, not proof of every successful write's RF3 durability or receipt
transcript.

The scheduler changes only local queuing into the already-existing K-file
publication range. Per-item principal, session, handle, lease, fence,
generation/CAS, receipts, Sync and close outcome remain independently checked.
No wire format, volume format, Raft record, or confirmation boundary changed.

## Evidence roots

All directories are under `/srv/compactfs-xfs/disk4`:

- `cpfs-multiwriter-benchmark-2hnbucl1` — off, c8
- `cpfs-multiwriter-benchmark-i0ygv_ze` — 3 ms, c8
- `cpfs-multiwriter-benchmark-g4xgcdg5` — 3 ms, c8 repeat
- `cpfs-multiwriter-benchmark-syax2ydt` — off, c8 repeat
- `cpfs-multiwriter-benchmark-q_ywjqwc` — 1 ms, c8
- `cpfs-multiwriter-benchmark-n9hhqrcd` — 5 ms, c8
- `cpfs-multiwriter-benchmark-vdpjulyd` — off, c1
- `cpfs-multiwriter-benchmark-ifenvl50` — 5 ms, c1

## Decision

Keep the default at `0`. A 3–5 ms window is useful only for explicitly
high-concurrency scalar workloads after a workload-specific latency budget is
accepted. A crash-prefix and interleaved, clean-ELF qualification is still
required before recommending production enablement.
