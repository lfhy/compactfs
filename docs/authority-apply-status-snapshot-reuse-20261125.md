# Authority apply snapshot reuse (2026-11-25)

The preceding `journalStatus` change removed dynamic Raft decoration from FSM
watermark checks, but one command still copied the same journal state before
`storeCommittedEntry` and again before `applyEntryTx`. The serialized weighted
and HashiCorp apply paths now pass the first persisted-watermark snapshot into
the commit helper, then pass the post-commit copy into native Apply. Duplicate
replay also reuses that snapshot. Public wrappers still capture a fresh copy
when called outside the apply gate.

`applyEntryTxWithStatus` clones `DomainApplied` immediately before modifying it
because the commit helper has published its post-commit state. This preserves
the `Authority.mu` ownership boundary observed by concurrent `Status()` calls;
the race suite caught and fixed the first shared-map version before commit.

The change removes local snapshot/map-copy work only. It does not combine
bbolt transactions, alter Raft WAL or quorum confirmation, skip native
integrity checks, change RF3 confirmation, or change the volume format.
Authority ordinary and race tests pass; a fresh disk4 A/B is required before
any end-to-end performance statement.
