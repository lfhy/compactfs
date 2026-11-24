# Authority journal-status hot path (2026-11-25)

FSM apply code only needs the persisted journal/native watermarks (`Last`,
`Committed`, `Applied`, `Pending`, `HeadHash` and `DomainApplied`). It does not
need the current Raft role, term, readiness or active-term fence: those belong
to client admission and diagnostics. Before this change, each apply-side
check called `Status()`, which cloned `DomainApplied` and then took the
consensus engine status lock to decorate dynamic fields.

`Authority.journalStatus()` now takes the same lock-protected state snapshot
without consensus decoration. `storeCommittedEntry`, `applyEntryTx`, weighted
`applyWeighted`, and HashiCorp `applyRaftEntryTx` use it for journal and replay
checks. Admission (`weightedTransact`/`weightedView`), activation, leader
promotion, snapshots and diagnostics continue to call full `Status()`.

This is an in-process CPU/lock reduction only. It changes no WAL, bbolt
transaction, native Apply, RF3 confirmation, lease/fencing, or volume format
boundary. Apply tests and the authority race suite pass; a fresh disk4 A/B is
required before making any end-to-end performance statement.

