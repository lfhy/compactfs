# Write path: one generation view per K=8 begin/prepare batch

2026-12-09. Scope: `fs/cluster/files` K=1..8 whole-file `direct.begin_prepare_batch`
credential signing and the product `cmd/server` batch issuer. This is a same-host
mechanism and diagnostic A/B record, not a cross-host, power-loss, 24-hour or
formal performance qualification.

## Problem

The batch protocol already committed one discovery/test TSM range for K files,
but every item still called the scalar `handleDirectPrepare`, and its `grants()`
helper called `issueBatch` immediately. In production `IssueBatchAtGeneration`
is `authorityBatchIssuerChecked`, whose `view(...)` performs one fresh Authority
`ViewBarrier`. A clean 8-file batch therefore took eight fresh quorum reads and
eight issuance calls even though it was already one bounded prepare batch.

## Change

- `fs/cluster/files/direct.go` splits `grants()` into `buildGrants()` (derive the
  exact replica targets and unsigned grant scopes) and the existing signing
  wrapper. Scalar callers keep immediate signing.
- `fs/cluster/files/direct_deferred_grants.go` collects the independent groups
  from a batch and signs every grant once through `s.issueBatch` after all items
  have reached their exact prepared state. Credentials are copied back to the
  same `directObject.Grants` the reply carries.
- `fs/cluster/files/direct_prepare_operation.go` defers only credential signing
  when `batchDeferredGrants` is present. The plan, descriptor, upload/attempt
  ID, lease epoch/fence, CAS checks, object installation and error cleanup are
  unchanged.
- `fs/cluster/files/direct_begin_prepare_batch.go` creates the collector only
  for a generation-bound issuer and signs only when every item prepared. A
  signing error drops every prepared plan before returning the RPC error.
- `cmd/server/data_auth.go` keeps one fresh `view` but splits raw Auth signing
  at the existing `auth.MaxIssueBatchGrants = 16` boundary. K=8 × RF3 = 24
  grants becomes 16 + 8 calls inside the same generation-bound view; every
  returned credential stays in exact grant order.

No wire field, volume format, capability, Sync boundary, RF3 receipt, lease or
fence semantics change. `batchDeferredGrants` is `json:"-"` and exists only in
the server-side request copy.

## Failure behavior

`TestDirectBeginPrepareBatchDefiniteGenerationFailureDropsEveryPlan` installs an
issuer that refuses the whole batch, uses K=4 and asserts: one issuer call, no
final publication RPC, and zero leases, pending begins, reserved batch slots and
cleanup permits after bounded polling. `TestDirectBeginPrepareBatchSignsAllGrantsInOneGenerationView`
uses the real three-voter/three-RF3-Local fixture, K=8, asserts one issuer call,
one `ViewBarrier`, 24 signed grants, all `combined`/`durable_closed`, and zero
leases/pending/reserved slots. `TestAuthorityBatchIssuerChunksRemoteSigningInsideOneFreshView`
asserts 24 grants produce one view and remote signing chunks `[16, 8]` with
ordered credentials.

## A/B setup

- Host: single Xeon Gold 6336Y host, `CGO_ENABLED=0 GOWORK=off`.
- Fixture: real three-voter Authority + three `backend.Local` RF3 Data trees,
  bbolt placement/native/meta stores, production plans (`MaxPlans=64`), product
  range registration, fused release and fused batch release.
- Root: `/srv/compactfs-xfs/disk4/mw-deferred-ab-20261209/` (isolated disk4).
- Benchmark: `BenchmarkDirectWholeFileConcurrentWriteLanes`, K=8,
  `-benchtime=64x -count=4` for writers=8 and `-benchtime=32x -count=3` for
  writers=1.
- Control: the same working tree with a temporary, uncommitted test-only switch
  that made the batch loop fall back to the old per-item `grants()` call. It was
  removed before this commit. Both sides installed the same test-only
  `IssueBatchAtGeneration` that performs one real `ViewBarrier` per issuer call,
  so the only product difference is 8 per-item calls versus 1 deferred call.

## Results

writers=8, K=8, four runs each (files/s):

| lane | run1 | run2 | run3 | run4 | median |
| --- | ---: | ---: | ---: | ---: | ---: |
| per-item grants (control) | 292.7 | 316.8 | 310.1 | 299.3 | 304.7 |
| one deferred batch view | 302.5 | 317.5 | 328.8 | 329.9 | 323.2 |

Median throughput: +6.05%. Median p50 per-file latency: 19.61 ms → 14.39 ms
(-26.6%). Median p99: 45.97 ms → 48.34 ms (+5.2%, not a tail improvement).
Median `authority-tx/file`: 1.695 → 1.754; median `proposals/file`: 0.603 →
0.628. The structural metric is exact: `issuer-calls/op` is 8.000 in control and
1.000 with deferred signing for every 8-file batch, with 24 grants in both
lanes.

writers=1, K=8, three runs each (files/s):

| lane | run1 | run2 | run3 | median |
| --- | ---: | ---: | ---: | ---: |
| per-item grants (control) | 224.4 | 236.4 | 231.6 | 231.6 |
| one deferred batch view | 225.8 | 244.2 | 246.8 | 244.2 |

Median throughput: +5.44%; median p50 4.255 ms → 4.071 ms; p99 5.627 ms →
5.052 ms. These are single-host fixture numbers; the p99 movement and the small
`authority-tx/file` increase at writers=8 are reported as observed, not as a
qualified performance claim.

## Boundaries

- Same-host loopback fixture with real bbolt and `backend.Local`; not a
  multi-process product binary, not cross-host, not physical power loss, not a
  24-hour soak and not formal performance qualification.
- Every file still performs its own Prepare, placement reservation, RF3 PUTs,
  lease/fence/epoch/CAS, native Apply/Sync, receipts and `durable_closed`.
- A mid-batch generation change or issuer error now fails the whole batch and
  drops every prepared plan; no partial credential batch is returned.
- Writers=32 K=8 was not run in this matrix; the known Data capacity boundary
  remains as recorded in the earlier write-path notes.
- One preliminary control `-count=2` run hit the benchmark's exact
  `combined`-path assertion when a single item took the legitimate
  `create_lease_fallback` path at batch 50. The four control runs reported
  above are all-pass; the fallback lane was not deferred-grant code and the
  benchmark correctly refuses to count a fallback as a combined-batch result.
