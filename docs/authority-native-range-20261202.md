# Explicit native-domain Authority range (2026-12-02)

`Authority.RegisterNativeRange(domains ...string)` allows a complete ordered
native-domain range to share two durable Authority journal transactions:
committed/Pending first, Applied only after every original native Apply/Sync
succeeds. For the mechanism's primary/suffix pattern this replaces four journal
transactions with two, including K=1. This commit is a kernel primitive only;
production Meta/Files registration and throughput measurement remain pending.
The source baseline is `84b1a778`.

Registration is explicit, owned and immutable before consensus starts. It
requires 2..64 distinct already registered non-WAL-only domains and at least
one existing NativeBatch callback; ambiguous patterns sharing a first domain
are rejected. Repeated-domain patterns such as A/B/A are rejected. No
application command, volume, journal-entry, snapshot or wire format changes.
HashiCorp and paired engines retain their paths.

Under raftApplyMu, the weighted adapter attempts the new path once at the
start of the complete supplied command slice. The cut must be fresh/stable;
all original hashes, sequence/previous links, identity rules and encoded
count/byte limits must pass. The run-length domain pattern must match exactly.
Incomplete, malformed, control, abort, unknown, WAL-only, old/pending,
oversized and extra-suffix slices return to the original loop without any
pre-scan journal/native mutation. That original loop still applies its valid
prefix and retains its old failure contract. Existing tests are not weakened
or rewritten to treat a changed prefix as success.

For an eligible range, the first default synchronous bbolt transaction writes
each original committed Entry plus the complete Pending cut. Native callbacks
then run in original order. Singleton runs use the original scalar Apply;
longer runs use the already registered NativeBatch when available, otherwise
the original per-entry Apply. Their native Sync obligations remain. A private
clone of DomainApplied supplies native predecessors and cannot publish an
Authority prefix. After all native success, one final synchronous transaction
updates every domain cut and Applied. Late caller cancellation does not add a
new short circuit between successful native durability and the final marker.

After the first transaction, any Apply/Sync/final-marker failure leaves the
whole range committed/Pending and Authority Applied at its old cut. The adapter
returns zero applied commands for this entire opted-in group; it never returns
a successful native prefix, mints a proof or retries inline. Raft fail-closed
behavior remains. Scalar idempotent replay must reapply/sync each original
entry, even when a native database is ahead, before readiness is restored.
Snapshots and compaction continue to reject incomplete cuts.

This is not a cross-domain transaction or atomic RAM visibility guarantee:
a native callback can publish its own state before a later callback fails.
Authoritative reads still require the real Raft read barrier and apply lock;
partial native work cannot substitute for Authority Applied or proof validation.
No lock, TTL or local cache replaces distributed quorum.

Tests use real bbolt native fixtures with explicit Sync and, separately, three
authenticated TCP/WebSocket weighted voters in one process. They cover K=1/8/63,
64-domain registration, actual per-node journal Tx IDs, original payload/hash
chains and native Sync counts; caller cancellation and blocked authoritative
reads; store/Apply/Sync/panic/mark failures; exact fallback comparisons; and
scalar replay without registering the new API. The Authority/Raft reopen tests
keep the fixture native databases open, so they are not native cold-open,
SIGKILL or power-loss evidence. Real placement/namespace old/new crash coverage
and production registration are the next independent step.

Private artifacts are under
`/srv/compactfs-xfs/disk4/cpfs-native-range-zridik8m`.
Frozen patch SHA-256:
`5d3b70ee1728c8c0783cf89db72e22633acba4f326ca615ca97e056d2e0b60a7`.
Complete private Authority normal/race exited zero in 82.092/124.710s; focused
normal in 3.694s. The original-source API check and seven deliberately incorrect
mechanisms all actually failed their assertions: borrowed pattern/frontier,
ignored extra suffix, disabled range, payload-only size bound, returned native
prefix, and singleton NativeBatch. Their raw sources/logs/hashes remain in
manifest.json. The initial test compile error and corrected control/encoded-byte
fixture coverage gaps are retained and not reported as passes.

Main-tree gates use `TMPDIR=/srv/compactfs-xfs/disk2/t.l0YS`, `GOWORK=off` and CGO
zero except race. Authority normal, then repository normal, then Authority race
are serialized to avoid the existing fixed-port test-suite interference:

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

Main-tree Authority normal/race exited zero in 78.895/127.202s. The full
repository test repeat (cached), vet and pure-Go trimmed build exited zero.
Raw main normal/race/repository logs and their SHA-256 values are bound in
`main-gates.json` beside the frozen private patch. Earlier completed tool
sessions were unavailable after context compaction; repository/vet/build were
repeated to obtain explicit exit codes, with no overlapping Authority suites.

No new throughput or formal performance result is claimed. Production wiring,
exact-ELF comparison, full real-native crash windows, product migration/rollback,
cross-host and physical power loss remain OPEN. Tests and artifacts use isolated
disk2/disk4 paths and do not touch `/data1` or user services.
