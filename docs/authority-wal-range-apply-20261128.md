# WAL-only Authority range application

This step implements the missing application side of explicit weighted Raft
batching on parent `21a7a20`. A fresh range of independently encoded WAL-only
commands can share one synchronous Authority journal transaction and one RAM
publication. The old primitive only combined the Raft WAL transaction; it still
performed one Authority transaction per lease event.

## Implementation and boundary

- `utils/raft.Config.ApplyBatch` optionally receives a bounded, individually
  verified, contiguous committed command range. Entry/Data ownership is private
  to the callback. Noops keep the original scalar progress path; oversized
  legal single commands keep scalar Apply, which remains required. The exact successful prefix advances before an error
  closes admission. Partial success without an error and invalid counts fail
  closed. Snapshot, restore and Close retain the original Apply ownership.
- `Authority.RegisterWALOnlyBatch` explicitly registers one range stager.
  `TransactWALOnlyBatch` plans at most 64 original commands/8 MiB encoded bytes
  under the existing admission gate, checks the same cut/activation/term as
  ordinary Transact, then uses `ProposeBatchInTerm`. Native domains and other
  engines cannot use this API. Smaller Raft limits can still reject a proposal.
- The weighted adapter combines only a fresh, stable, consecutive range in
  one registered domain. It validates each original entry/hash/identity/chain,
  writes all canonical journal entries and the final applied/domain watermarks
  in one default synchronous bbolt transaction, then calls Publish once. Old
  prefixes, aborts, native and unregistered domains keep ordered scalar Apply.
  A malformed suffix cannot suppress a valid preceding prefix.
- Writerlease registers `stageBatchApply` and exposes explicit `AcquireBatch`.
  Planning clones bounded state and advances private state in caller order;
  staging borrows the manager lock once and publishes the complete private
  state only after durable journal commit. Scalar and range validation share
  the original delta rules. Each selected caller's cancellation constrains the
  group. Indeterminate records are exact cleanup identities, never successful
  grants or permission to retry individual commands.

These are local Go composition interfaces, with no new network RPC. The
original Entry, lease v1/v2 events, Raft WAL/wire and snapshot/volume formats
remain readable by the scalar paths. Quorum, fencing, native Sync and Apply
completion still precede success. No global consistency lock, TTL shortcut,
NoSync change or public Sync error-check bypass was introduced.

## Validation evidence

The isolated artifact root is
`/srv/compactfs-xfs/disk4/cpfs-authority-apply-batch-20261128.culzlwvz/`.
All test data uses disk4, CGO_ENABLED=0/GOWORK=off; race uses CGO_ENABLED=1.
The artifact retains commands, logs, source binding and negative controls.
All five root gates passed with unchanged Go/module inputs before and after
execution (source manifest: 1407 files; SHA-256
`ffc816d47a6aac02f52ac86367c2cc11f4b5521fa504e954e41d1d5aca04e27b`).

| Root gate | Result | Wall seconds |
| --- | --- | ---: |
| affected | PASS | 48.116 |
| race | PASS | 61.015 |
| full | PASS | 63.401 |
| vet | PASS | 2.085 |
| build | PASS | 4.506 |

Affected/race gates cover utils/raft, cluster/authority and cluster/writerlease.
Full tests, vet and the trimpath product build use the required pure-Go flags;
race uses CGO_ENABLED=1. The built ELF SHA-256 is
`581f2a1be4af1770357769190b8a4559af0d8301df51efe5df1b529f527ffb37` (parent revision plus dirty implementation).
No actual throughput A/B was performed for this explicit-interface step.
Independent read-only evidence audit passes 1,463/1,463 checks (source, five
QA logs, ELF, exact negative overlays, network originals and document scope).
`audit.py` and `audit.json` remain in the artifact. The first audit checker
incorrectly required the literal text Tx+3 instead of the equivalent sentence;
its script/result are retained as audit-v1, and only that checker was corrected.

Three authenticated TCP/WebSocket voters with independent Authority DBs each
apply three original commands in exactly one journal transaction, with actual
remote whole-tail ACKs and scalar-only registration/reopen. Network normal and
race logs are retained in the root artifact and the independent network root
`/srv/compactfs-xfs/disk4/cpfs-wal-batch-network-20261128.H1g0sz9c/`.
Its manifest SHA-256 is
`3927dfb7d8d64c42dfdb2f0f99d5c6bcf9a0c8015f7c185f58d19743a40dd800`.
These are three networked voters in one process, not a three-process or
cross-physical-host test.

Two isolated source-overlay negative controls failed as intended. Disabling
only the production ApplyBatch hook restores three Authority transactions;
removing only the batch admission-cut guard reaches stale sequence 1 during
real reactivation and poisons Raft with divergent history. The production
source remains unchanged; both overlays and complete FAIL logs are retained.

The Authority regressions compare one range transaction with three scalar
WAL-only transactions, inspect every canonical original journal entry, and
cover malformed suffixes, stage failures, rollback, cancellation before commit
and mandatory publication after commit. The real reactivation regression also
checks the batch admission cut before resource-owning preparation.

Linux subprocess SIGKILL adds a three-command weighted batch at the existing
before-transaction, after-durable-before-publication and local-Apply-return
boundaries. Cold DB inspection verifies an empty or complete three-entry cut;
two fresh opens rebuild through ordinary scalar ReplayDomain. This tests local
process crashes at Authority's FSM boundary, not physical power loss or a
writer's distributed acknowledgement. Existing single/HashiCorp cases remain.

## Remaining performance work

Files still calls scalar Acquire. This commit adds no automatic collection
window and does not claim an end-to-end throughput improvement. The next step
must wire actual concurrent requests outside the Authority gate, prove real
groups larger than one and reduced application transactions, then run a fresh
matched A/B with its matrix and threshold declared before execution. Collection
inside prepare can block the admission work needed for later requests to queue;
the earlier rejected cohort candidate is not restored.

The historical approximately 20.6x write gap remains OPEN. Single-writer latency,
full current-HEAD qualification, HashiCorp migration/operator fencing, RAID/EC
online rebuild writes, cross-physical-host and physical power-loss evidence
remain separate unfinished work.
