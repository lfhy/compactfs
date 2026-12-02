# K-file whole-file final publication batch (2026-12-02)

## Scope

This change adds the optional `Client.CreateDataWriteCloseBatch` path for one
through eight new fixed/raw files sharing a parent. It composes the existing
bounded create+writerlease batch with one `direct.begin_prepare` and three RF3
PUTs per file, then publishes all K prepared objects and all K namespace
mappings in one ordered Authority range. After the shared create range, the K
independent prepare/upload chains run concurrently under their distinct files,
leases and `writeMu` gates; the final range still uses the caller's order.

The final range contains:

1. K placement commands, one per object;
2. one native `namespace` command containing all K prospective inode images.

The prior draft prepared K independent namespace plans. Each plan retained the
namespace `mutationMu`, so the second plan deadlocked the first request. A new
Meta `ModificationPreparer.PrepareBatch` and Core
`PrepareExternalDirectBatchAdmitted` now reserve the namespace mutation order
once, lock the K core files in stable inode order, and publish all images only
after the exact bound range sequence.

## Correctness boundaries

- Every item revalidates its exact durable lease, handle, principal, session,
  shared file, object, descriptor and three signed RF3 receipts before proposal.
- The placement and namespace commands remain in one ordered weighted-Raft
  range. Each command still performs native Apply and Sync; quorum, RF3,
  Lease/Fencing/CAS, expiry and confirmation boundaries are unchanged.
- The namespace command binds the exact first namespace sequence after the
  placement prefix. A mismatch enters sticky recovery and publishes no RAM.
- Core and Meta `Publish` install deferred gate release. A panic after a durable
  range cannot retain the namespace mutation reservation or file/op gates; the
  recovery barrier is entered and the caller reports an unknown outcome.
- Only files that still carry a first-write lease enter the final RPC. A clean
  create-lease fallback keeps its already completed `writeSyncClose` result.
  Mixed fallback sends only the leased subset and maps acknowledgements back to
  original indices. A fallback-only request sends no final RPC.
- The final client call checks the create generation before sending. A changed
  generation returns `ESTALE` without an RPC.
- Unknown or missing session returns `EBADF`; principal mismatch returns
  `EACCES`; missing or mismatched handle/lease returns `EBADF` or `ESTALE`.
  Only sorted shared-file `TryLock` contention waits and retries.
- A mapping may commit while the following core Close fails. That item retains
  its handle and reports `mapping_committed_close_pending`; it is never reported
  as `durable_closed`.
- Per-file preparation and RF3 upload overlap across K, but any failure cancels
  sibling work, waits for all goroutines, aborts plans already prepared and
  sends no final range.

## Tests

Focused tests cover K=1, K=3 and K=8; two ordered ranges with 4 payloads for the
create range and K+1 payloads for the final range; nine RF3 PUTs for K=3; full
readback; duplicate names before proposal; all-file and mixed create-lease
fallback; subset acknowledgement mapping; expected-generation mismatch without
an RPC; unknown session, unknown handle and principal mismatch returning a
definite error under a two-second guard; unknown request fields and an
over-limit item array; a malformed reply item count; sorted `TryLock` contention
that retries and then succeeds; and a lost final ACK that leaves the committed
mapping visible, reports `unknown` for every item and performs no replay. Meta
tests cover one-command K-inode preparation, exact publish, sequence mismatch
with lock release and sticky recovery, failed preparation and Abort reservation
release, and duplicate inode rejection.

Completed gates for this change:

```text
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./fs/core ./fs/cluster/files
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

The ordinary full test suite, targeted race suite, vet and pure-Go build pass.
These are same-host three-voter fixture results. No new throughput number is
claimed here; the exact-ELF K=8 versus eight scalar writes A/B is a separate
step. Cross-host, SIGKILL/reopen during this batch and physical power loss remain
open.

