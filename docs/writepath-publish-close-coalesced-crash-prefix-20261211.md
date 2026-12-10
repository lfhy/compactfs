# Coalesced scalar publish-close SIGKILL crash prefix (2026-12-11)

## Scope

`TestScalarPublishCloseCoalescedNativeSIGKILLReopens` exercises the adaptive
server-side coalescer at the same real three-voter / three-RF3-Local fixture
used by the existing whole-file batch crash test.

The child prepares three files through three independently authenticated
sessions, starts all three `direct.publish_commit_close` requests together,
and requires the server coalescer to assemble one K=3 final range. The test
then kills the whole child process at four boundaries:

- before the native placement batch;
- after the native placement batch Sync;
- after exact post-commit proof confirmation; and
- after all three `durable_closed` replies.

It runs with both the non-fused final range and the fused placement, namespace
and writerlease-tail range. The parent independently checks the stopped
Authority/Raft/native images, reopens the same roots with fresh processes,
replays the committed prefix, verifies all three payloads and RF3 records,
checks watermarks and lease cleanup, and performs a new whole-file
create/write/Sync/close/readback.

## Results

The new matrix passes in 10.350 s. The combined old batch and new coalesced
crash matrices pass two repetitions in 49.141 s. The coalesced matrix passes
under `-race` in 12.593 s, including the child helper's
`WARNING: DATA RACE` check after SIGKILL.

No wire, capability, resource, volume, Sync, RF3, lease, fence or CAS boundary
changed. This is a same-host process-SIGKILL test, not physical power loss,
cross-host evidence, a torn native Tx/Sync test or formal performance.

## Status

This closes the missing crash-prefix slice for the coalesced scalar final
path. It does not qualify physical power loss or every RF3 receipt, and it
does not change the default coalescing window (`0`).

The maximum K=8 form, including the test-only deterministic arrival seam and
its normal/race results, is recorded in
[writepath-publish-close-k8-crash-prefix-20261211.md](writepath-publish-close-k8-crash-prefix-20261211.md).
