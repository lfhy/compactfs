# Consistent local Raft store observations

The [actual first-start counterexample](migration-rollout-real-activation-readback-20261203.md) shows why a changing live raft.db byte hash cannot describe an authorized activation transition. This step adds the narrow owner-side logical observation needed for a later repair. It does not fix the coordinator or authorize serving.

`raftstore.Store.Observe(ctx, ObservationLimits)` reads the three original stable/uint64/log buckets through the existing owned bbolt handle in one read transaction. Every returned key/value/log payload is independently owned. Both limits are mandatory, at most65,536 total records and64MiB of stored key+value bytes; each record is charged before decoding/copying. Errors, cancellation and exceeded bounds return a completely zero observation. It rejects missing/extra top-level or nested buckets, malformed uint64 values, invalid log keys/index/term/type and duplicate/unknown/omitted/trailing JSON fields. Index/Term/Type/AppendedAt null is invalid; original Data/Extensions null remains valid. Original sparse logs remain visible, with no invented snapshot coverage.

`hashicorpraft.Node.ObserveStore` binds that observation to immutable Node identity and checks every present configuration log against its exact static configuration, including historical entries. Its existing startMu protects the store handle from Start/Close overlap; it does not serialize Raft writes or provide distributed consistency. Direct Store callers must own the Close lifetime. Context is checked before work, per record and before success; it cannot interrupt waiting for that lifecycle guard or bbolt transaction acquisition.

The v1 domain-separated, length-framed digest covers canonical logical bucket content; Node adds version/identity/store digest binding. Raw byte counters, database layout and a signature are not part of that logical digest. JSON whitespace can change raw Bytes while keeping the same logical hash, as tested. No buckets, on-disk/wire/volume/snapshot format, persistence writes, Sync, quorum or confirmation boundary changes. This is an additive utility Go API, with no CLI/TOML/export/storage-option path or new distributed protocol.

Snapshots/coverage, FSM/application state and volatile commit/applied/leadership/quorum are deliberately excluded. A later authorized migration proof must bind those separately. A caller can inspect actual LogBarrier records without treating sparse WAL or a local mutex as a serving proof. The APIs are not yet used by Authority/coordinator production migration.

Tests use real bbolt transactions: a writer commits one new generation across all three buckets while the observer's transaction remains open; the current result stays entirely old and the next observation sees the new generation. Bounds, pre/in-transaction cancellation, transaction release, caller byte mutation, actual corrupted DB records and legacy nil payloads are covered. Linux Node tests observe original ReadBarrier records and unchanged prefixes, reject foreign historical configuration followed by a correct latest configuration, reject nil/pre-canceled/unstarted/closed/poisoned states, and overlap observation with Shutdown to verify handle lifetime. These are local tests, not product process/migration/power-loss or throughput qualification.

Final isolated focused normal/race exit0 (wall2.289s/5.695s). The initial focused source/logs remain separately retained. Independent static review and root review cover the exact final four new Go files; all original1,581 Go/module files remain unchanged. Main complete gates follow, with GOWORK=off and isolated disk2 TMPDIR:

| Command | CGO_ENABLED | Exit | Wall seconds |
| --- | --- | --- | --- |
| `go test -p 1 ./utils/raftstore ./utils/hashicorpraft` | 0 | 0 | 12.500 |
| `go test -p 1 -race ./utils/raftstore ./utils/hashicorpraft` | 1 | 0 | 17.612 |
| `go test ./...` | 0 | 0 | 117.623 |
| `go vet ./...` | 0 | 0 | 1.633 |
| `go build -trimpath -o bin/compactfs .` | 0 | 0 | 4.343 |

All1,585 Go/module inputs and gate-log hashes were verified after execution; gofmt, added local links and git diff --check pass before commit. Exact source, patch, ELF and result bindings are in the [JSON](raftstore-consistent-observation-20261203.json). Raw artifact: `/srv/compactfs-xfs/disk2/cpfs-consistent-raft-observation-20261203-jfwe0gpv`. Build/dependency caches are reused; datasets/TMPDIR are isolated on disk2 and no /data1/user-service action occurs.

The real coordinator activation/readback failure remains OPEN and its original FAIL is unchanged. Next bind a versioned authorized transition without dropping complete pre-release/offline/tamper/intact-root rollback checks, and cover actual Meta FenceAll/Auth Bootstrap application effects. Formal current old/new, full operator conversion/rollback, cross-host and physical power-loss gates remain OPEN. No performance claim or new matrix comes from this primitive.
