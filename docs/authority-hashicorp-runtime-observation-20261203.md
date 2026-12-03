# Authority owned HashiCorp runtime observation (2026-12-03)

Implemented `Authority.ObserveHashiCorp` on base `e962fa83`. This is the next local foundation for repairing the reproduced first-start activation/readback conflict. The coordinator still fails closed: no inventory comparison, receipt, hold/release, rollback or serving rule is relaxed.

The owner retains the existing Authority gate, joins a real Raft `ReadBarrier` future, checks the leader term, then retains `raftApplyMu` while reading persisted application state, optional FSM/control records and the exact journal head in one Authority bbolt transaction. The disk cut must be fully applied and agree with RAM. Every registered domain must supply a native watermark reader and match that cut. `Node.ObserveStore` captures the already owned Raft database through its single read transaction, binding the immutable static identity. No second descriptor hashes mutable `raft.db` bytes.

The version-1 result owns its maps, byte slices and head payload. It includes the application/FSM cut, native watermarks, complete bounded store observation and separately captured Raft statuses. A fresh empty runtime may have no FSM callback watermark yet; `FSMPresent` records that absence explicitly, while nonempty application state without a watermark is rejected. An existing non-snapshot FSM log is checked against the watermark; a missing log remains missing. A snapshot watermark hashes its image, so a retained log at the same index is not a substitute for snapshot validation. `FSMLogMatched` never proves coverage or that every observed tail log committed. Replicated clear-control markers are checked against their present command; local HashiCorp control coordinates cannot exceed the captured FSM/Raft frontier. Foreign-engine snapshot provenance keeps its original index space and is never compared as a target Raft index.

Mandatory shared limits count the raw Authority state/FSM/head/control key/value records, native domain names plus uint64 watermarks, and Raft store records. Hard caps remain 65,536 records and 64 MiB. The domain-separated SHA-256 binds the returned versioned value, excluding its own digest. It is a content digest, not a signature.

Every error returns an entirely zero result. Cancelled contexts, invalid bounds, unsupported/unstarted runtimes, fences, suspension, poison, changed leadership, incomplete or divergent state, corrupt records and missing/mismatched native readers fail closed. The gate keeps Close from releasing borrowed handles. Native readers must not reenter Authority. Cancellation cannot interrupt a mutex/bbolt acquisition or a native reader that ignores its context.

This call appends a real durable Raft barrier. It is not a side-effect-free status operation. Existing local locks protect object lifetime and the application cut; they do not provide distributed consistency by themselves. Barrier/Close are never called while holding `raftApplyMu`.

The result excludes validated snapshot files/coverage, complete historical journal verification, native content hashes, migration authorization and product service readiness. It is not a cross-database atomic snapshot, leadership lease or serving token. No production caller or new distributed wire protocol is added in this step. Volume, journal and snapshot formats, Sync, RF3, quorum, lease/fencing and acknowledgement boundaries are unchanged.

Actual production integration still needs an explicit versioned service hold and authorized initialization transition. Meta's activation callback checks available Data members; `FenceAll`, `BindAuthorityIdentity` and service opening happen afterward in the supervisor, before Files readiness. Auth's callback calls Bootstrap: it is an application no-op for a nonempty migrated cut, while still executing a real barrier; a fresh empty cut may write a seed. A callback-only receipt cannot cover the full product boundary.

## Verification

All commands below ran with `GOWORK=off`; test data stayed in isolated disk2 directories; each gate records its owned short disk2 TMP root to keep existing Unix sockets within platform path limits. Existing and new affected-package concurrency tests ran under race. Repository tests, vet and the required pure-Go trimpath build all exited zero; source inputs and log SHA-256 were verified before/after the gates.

| Check | Command | CGO_ENABLED | Seconds | Exit |
| --- | --- | --- | ---: | ---: |
| affected-normal | `go test ./fs/cluster/authority` | 0 | 86.415 | 0 |
| affected-race | `go test -race ./fs/cluster/authority` | 1 | 137.745 | 0 |
| repository | `go test ./...` | 0 | 117.890 | 0 |
| vet | `go vet ./...` | 0 | 1.563 | 0 |
| build | `go build -trimpath -o bin/compactfs .` | 0 | 4.078 | 0 |

The initial focused prototype run failed on a legitimate fresh-empty runtime without an FSM watermark and on a test mutation that did not change the stored base64 payload. Those original logs are retained; the implementation and mutation were corrected without removing the cases. The final exact source is bound by the main gate manifest. New tests exercise actual runtime/barrier/FSM and ownership failure boundaries; see [source](../fs/cluster/authority/hashicorp_observation_test.go). Full results, exact source/log hashes and environment are in the [machine-readable record](authority-hashicorp-runtime-observation-20261203.json). Raw logs and temporary databases remain at `/srv/compactfs-xfs/disk2/cpfs-authority-observation-20261203-tavta2fn`. This is local correctness evidence, with no throughput, product migration, cross-host or physical power-loss qualification. `/data1` and user services were untouched.
