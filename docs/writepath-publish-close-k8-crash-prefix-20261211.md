# Maximum K=8 coalesced publish-close crash prefix

Date: 2026-12-11

## Scope

`TestScalarPublishCloseCoalescedNativeSIGKILLReopens` previously exercised the
maximum coalesced final group with three files. It now prepares eight
independently authenticated files and requires the real server coalescer to
form one K=8 `direct.publish_commit_close` range. The test still SIGKILLs a real
child at all four owned boundaries:

- before the native placement batch;
- after the native batch Sync;
- after the post-commit proof is confirmed;
- after all eight `durable_closed` replies.

Every case cold-reopens the original WAL/placement/native stores and checks the
Authority, Raft and native cuts, all eight RF3 object payloads, namespace
mappings, watermarks, lease cleanup, and a new post-recovery write/readback.
Both the non-fused and fused native-range forms run.

## Why a test seam was needed

The coalescer's collection window is bounded at 5 ms and grouping is
opportunistic. A `-race`-instrumented child scheduled the eight HTTP handlers
slowly enough that the first window contained five calls and the next contained
three. That is legal production scheduling, but this crash test deliberately
needs the maximum K=8 range: its proof committer must observe the exact
eight-placement-command range plus the namespace (and optional writerlease)
tail.

`ServerConfig.publishCloseArrival` is therefore a package-private, nil-only-in-
production seam. When set, it runs after caller admission and before queue
ownership; the helper holds every admitted call until eight have arrived, then
releases them into the real queue and the real five-millisecond collection.
It does not bypass ownership, cancellation, validation, receipts, leases,
fencing, CAS, Sync or the durable-close outcome, and production never sets it.

The placement reservation fix in commit `2b78a579` is independent: it keeps a
definite all-rejected group's reservations valid for the scalar fallback. This
test now also proves that a full K=8 group, rather than a split group, reaches
the crash boundaries.

## Results

- Normal, one full matrix: PASS 10.85s; every witness reports `group=8
  batches=1`.
- Focused `-race`, one full matrix: PASS 14.67s; every witness reports
  `group=8 batches=1`.
- Both fused modes and all four boundaries pass; the K=8 map and RF3 payloads
  cold-recover, and the new post-recovery write commits and reads back.

Isolation for the runs was under `/srv/compactfs-xfs/disk2/` with a dedicated
`TMPDIR`; no benchmark or test data was written under `/data1`.

## Limits

Same-host real child-process SIGKILL only. This is not a physical power-loss,
torn-write, cross-host, 24-hour or formal performance qualification. The
write-path coalescing default remains off.

