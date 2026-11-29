
# Direct durable sync elision (2026-11-29)

A successful direct write already returns only after the RF3 Data receipts,
placement publication, namespace mapping commit and the native metadata
`SyncMetadata` barrier have completed. The remote `File` client now records
that exact per-handle state in `directDurable`. Its following `Sync(true)`,
`Sync(false)` or `Fsync` returns locally while that state is still valid,
removing the redundant `file.sync`/`file.fsync` control round trip.

The state is cleared before `SetAttr`, `Truncate`, `Discard`, non-direct
`WriteAt`, and a new direct write or append. The gated mutations use a
context-aware, bounded per-file gate, so a waiting `Sync` or `Fsync` can still
return the caller's cancellation instead of waiting indefinitely on a process
mutex; non-direct `WriteAt` clears the proof before its remote transfer. A
successful direct write or append sets the state only after its final commit
reply. A failed or ambiguous commit therefore remains conservative and keeps
the server RPC path.

The fast path also takes the handle lifecycle read lock before consulting the proof. A handle closed before `Sync` or `Fsync` therefore still returns `EBADF`; the proof never turns a released server-owned handle into a successful local no-op.

`TestDirectWriteSkipsRedundantSyncAfterDurableCommit` uses the authenticated
WebSocket control path, real placement and three RF3 HTTP Data servers. It
checks zero `file.sync` and `file.fsync` calls after a committed raw write,
then checks that metadata mutation restores one `file.sync` call. A direct
write followed by `Truncate` likewise restores both `file.sync` and
`file.fsync` RPCs. The existing blocked-sync cancellation regression remains
covered by the same context-aware gate. Normal and race files-package tests pass.

This is a client-side duplicate-barrier elimination. It adds no wire field,
volume-format version, lease rule, quorum shortcut or persistence guarantee;
`Close` still performs its server-owned handle release. It is not a formal
throughput qualification, and the old in-process Afero versus distributed RF3
comparison remains open for a matched server-phase A/B.
