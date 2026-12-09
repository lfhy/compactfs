# Bounded Data admission queue for whole-file batches

Date: 2026-12-09
Scope: same-host fixture and real Data HTTP handler; product default capacity
Status: scoped PASS for the 8/32-writer × K=8 whole-file batch lane at the
production 16-slot Data default; cross-host, power loss, 24h retention and
formal performance remain OPEN.

## Problem

`ServerConfig.MaxConcurrent` defaults to 16 slots per Data process. The whole-file
K=8 batch path produces many concurrent replica PUTs: a batch of eight files
selects three replicas each, and several writers run at once. The Data server
previously checked its slot channel with a non-blocking `select` and returned
`503 data service capacity exhausted` immediately for every excess request,
even though the request was safe to queue: authorization had passed and the
body had not been read, the object lock had not been taken and no staging file
had been created.

At the production 16-slot default, the benchmark failed with a small number of
writers:

- `writers=8, files=8, Data=16`: 4 lanes failed at batch 0;
- `writers=32, files=8, Data=16`: 25 lanes failed at batch 0;
- the same 32-writer cell at `Data=64` still failed 14 lanes;
- only the historical fixture override `Data=128` passed.

The placement layer already retries the exact pre-admission refusal with a
bounded 30-attempt jittered budget. That is necessary but not sufficient: when
the server refuses instead of queueing, clients and replicas repeatedly
re-authorize and re-enter the slot lottery, and one exhausted replica cancels
its whole upload group. Raising the fixture override hides the production
default problem; it does not fix it.

## Change

`fs/cluster/data` now has a bounded admission queue shared by `Server` and
`Forwarder`:

- `ServerConfig.AdmissionWait` / `ForwardConfig.AdmissionWait`: zero uses
  `DefaultAdmissionWait = 2s`, valid 0..30s.
- `ServerConfig.AdmissionQueue` / `ForwardConfig.AdmissionQueue`: zero uses
  `DefaultAdmissionQueue = 4096`, valid 1..65536.
- `acquireAdmission` first takes a bounded waiter token, then waits for a slot
  in FIFO channel order with the request context and a timer. A full waiter
  queue or an expired wait returns the same definite `ErrBusy`; the response
  still happens before reading the body, taking the object lock or touching
  staging, so the existing `IsCapacityBusy` retry proof remains valid.
- The waiter is released as soon as admission returns, so it does not consume
  an operation slot.

This is local backpressure, not a distributed lock, TTL or consensus change.
It does not read or alter the RF3 receipts, writer leases, fences, CAS checks,
Sync boundaries or any on-disk format.

The test-only benchmark now accepts
`CPFS_WHOLEFILE_BENCH_DATA_CONCURRENCY=1..4096` (default 128, unchanged) so a
cell can be run at the production default 16 without changing production
defaults.

## Tests

`fs/cluster/data/admission_test.go`:

- `TestServerAdmissionWaitsForBoundedSlot`: with one slot and a blocking
  backend, the second request stays queued and succeeds after the first
  releases the slot.
- `TestServerAdmissionQueueIsBounded`: with one slot and a one-entry waiter
  queue, a third request gets the definite pre-admission `ErrBusy` without
  touching the object or staging.
- `TestServerAdmissionTimesOutWithPreAdmissionBusy`: with a 50ms admission
  wait, a second request gets `ErrBusy` after the bounded wait, leaves no
  object behind, and the first request still completes.

`-count=3` PASS 0.15/0.11/0.05s per iteration (0.948s package run), focused
race PASS 1.371s.

## Fixture benchmark

Command shape:

```bash
CPFS_WHOLEFILE_BENCH_ROOT=/srv/compactfs-xfs/disk2/... \
CPFS_WHOLEFILE_BENCH_OVERLOAD=1 \
CPFS_WHOLEFILE_BENCH_PRODUCT_RANGE=1 \
CPFS_WHOLEFILE_BENCH_DATA_CONCURRENCY=16 \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench 'BenchmarkDirectWholeFileConcurrentWriteLanes/writers=32-files=8$' \
  -benchtime=64x -count=1 -timeout 20m
```

At production `Data=16`, same-host three-voter/three-RF3-Local fixture,
`-benchtime=64x`:

| lane | writers | files/s | p99 ns | proposals/file | meta-commits/file | meta-syncs/file |
|---|---:|---:|---:|---:|---:|---:|
| off | 8 | 304.1 | 44,965,607 | 0.6577 | 0.5815 | 0.7065 |
| off | 32 | 271.6 | 178,952,691 | 0.8433 | 0.7687 | 0.8937 |
| v4 fused | 8 | 297.9 | 46,087,547 | 0.6206 | 0.6123 | 0.7373 |
| v4 fused | 32 | 261.4 | 271,501,136 | 0.7828 | 0.7742 | 0.8992 |
| off repeat 1 | 32 | 260.1 | 184,103,662 | 0.8459 | 0.7712 | 0.8962 |
| off repeat 2 | 32 | 284.7 | 167,617,163 | 0.8471 | 0.7747 | 0.8997 |

The fix makes all cells pass at the production 16-slot default; the 32-writer
off repeats are 260.1/271.6/284.7 files/s. The v4 lane is not a throughput win
in this matrix and its 32-writer p99 was worse in the single paired run
(271.5ms versus 179.0ms); no tail or throughput claim is made for v4.

Each cell creates at most 16,384 files, far below the 100,000 safety cap and
the global 1,000,000-operation matrix bound. Evidence roots:
`/srv/compactfs-xfs/disk2/mw-data16-fix-matrix-20261209/` and
`/srv/compactfs-xfs/disk2/mw-data16-queue-w32-count2-20261209/`.

## Boundaries

- Same-host loopback fixture with `backend.Local`; not a multi-host or
  production deployment measurement.
- The admission queue changes availability under bursty replica uploads, not
  durability: `durable_closed`, RF3 receipts, writer lease/fence/CAS and Sync
  are unchanged.
- A full queue still returns a definite 503; operators must size
  `MaxConcurrent`/`AdmissionQueue` for their client concurrency. No FIFO or
  starvation guarantee is claimed for callers beyond the channel's bounded
  waiter order.
- Cross-host, power loss, 24h retention and formal performance remain OPEN.

