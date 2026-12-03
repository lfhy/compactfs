# HashiCorp owned durable-state verification — 2026-12-03

This step adds `Node.ObserveDurableState` and `Authority.VerifyHashiCorpDurableState` on parent `e041687b`. It preserves `VerifyHashiCorpNativeState` v1 and all existing volume, CPFSAIM1, Raft command, acknowledgement and Sync contracts. There is no new RPC/CLI, distributed interface, serving grant or default-engine switch.

## Implemented owner boundary

`utils/hashicorpraft/node.go` retains the actual snapshot publisher and an owned snapshot directory descriptor. Start failure and joined Shutdown close that descriptor. `durable_observation.go` reads the existing owned raftstore in one transaction and separately reads the complete snapshot inventory, without a second raft.db handle, another publisher, or upstream Open/List's unbounded CRC/skip-corrupt behavior. Raw source/journal/store records, names and metadata/state files share mandatory limits of 65,536 records / 64 MiB before decode/copy. The already-typed engine configuration is obtained/validated/encoded before its encoded length is charged. These limits are not an RSS or arbitrary-state streaming guarantee; native scratch retains its existing owner limits. Actual file identities, sizes, timestamps and inventories are checked again; concurrent change fails. Invalid UTF-8 names reject rather than being replaced by JSON encoding. Published metadata/state must be canonical, bounded regular files with original CRC, envelope, static configuration, producer and index/term/configuration anchors. Legacy nil producer-map semantics remain unchanged. Temporary directories contribute only names/types, not incomplete contents.

`fs/cluster/authority/hashicorp_durable_verification.go` is the production consumer. It joins one actual ReadBarrier and the existing `raftApplyMu` window used by full journal/native verification. It binds persisted CurrentTerm/LastVoteTerm, actual static configuration, original source prefix, full current journal/FSM/control, and every registered native reader/verifier. Every published snapshot's complete journal prefix and opaque native image are reconstructed with its exact committed domain tail to the same current native contents. Full content comparison applies to zero tails too. Known contradictory retained records always reject, including records below a checkpoint.

Only the upstream highest-term/index snapshot is marked `RecoveryBase`; its retained suffix must cover every Raft index through the fixed endpoint and reconstruct application/control state. Older retained snapshots may lack a complete Raft suffix after compaction: their native comparisons do not claim recoverability. With no snapshot the real index 1 chain must cover the complete journal. Callback logs beyond the completed FSM reject; noop/barrier indexes do not masquerade as application completion. All snapshot/FSM/current-frontier/control index/term anchors must belong to one monotonic Raft history, including compacted anchors with no retained individual log. Exact current/legacy commands, aborts and retries of the current head retain their real wire semantics. Before/after Raft observations must have identical term and Last=Commit=Applied; this is fail/retry under concurrent traffic, not a distributed lock or cross-file atomic snapshot.

The returned DTO contains hashes/summaries, not secret native payloads. Input/callback/result ownership and zero-on-any-error behavior remain. No Restore, repair, startup permission or service publication occurs.

## Important proof limits

CPFSAIM1 stores an active fence/control pair, but no cleared control metadata. The result separately binds canonical live terminal clear metadata. `ControlLogMatched=false` means checkpoint fence=nil equivalence plus that observed metadata; it does not authenticate the missing historical clear log or claim the snapshot saved it. A future transition consumer must explicitly handle this boundary.

An exact snapshot-kind FSM payload or configuration checkpoint that is no longer retained causes safe refusal. Missing selected suffix, any corrupt published old snapshot, resource limits, file drift, publication/retention/compaction or advancing Raft traffic can also cause refusal even while the cluster is healthy. Current native reconstruction does not prove every old snapshot value before later writes overwrote it. These are local integrity checks, not signatures, all-member agreement, product readiness, a release plan or serving authorization.

## Validation and provenance

Final validation passed on all 1,633 frozen repository Go/module inputs: 1,624 unchanged, 4 modified and 5 new relative to the parent. The [sanitized JSON](hashicorp-durable-state-verification-20261203.json) binds exact commands, source manifests, ELF/log hashes, failed candidates, interruptions and independent resource audits.

| Gate | Seconds | Exit |
| --- | ---: | ---: |
| Focused normal, 44 passing leaves | 9.924203 | 0 |
| Focused race, 44 passing leaves | 23.648214 | 0 |
| Eight affected packages, normal | 185.308606 | 0 |
| Eight affected packages, race | 308.017856 | 0 |
| `go test ./...` | 113.663955 | 0 |
| `go vet ./...` | 1.599350 | 0 |
| `go build -trimpath -o bin/compactfs .` | 4.088136 | 0 |

Normal/race affected-package commands explicitly enabled both actual product fixtures. Each round has 8 Meta/Data child PASS logs and 9 rebound ports, 5 Auth child PASS logs and 6 rebound ports, plus 2 source-helper empty stderr logs whose stdout is a strict JSON protocol (not PASS lines). Full repository/vet/build commands unset the opt-ins; cached unchanged package results are not presented as fresh fixture execution. Six actual final focused test ELFs are retained; full-main individual test ELFs were not retained. The built product is the parent plus the frozen patch (`vcs.modified=true`), not a binary falsely labelled with the later commit revision.

Product SHA-256: `2579d59da6064ce4f113415f464fcd03ad03550b4b423f0cf000d3a2bf6d0ebb`. Artifact root: `/srv/compactfs-xfs/disk2/cpfs-durable-state-verification-20261203-7r64qsyt`. All runtime/TMP data are in owned disk2 directories, never /data1. Normal Go uses CGO_ENABLED=0/GOWORK=off; race uses CGO_ENABLED=1/GOWORK=off. Tests run on Go 1.26.0 linux/amd64; go.mod minimum remains 1.25.0.

The first focused run actually failed two new fixtures: the file-replacement hook ran during the earlier name scan instead of the state-file read, and the compaction assertion mistook lexicographic snapshot IDs for numeric index order. Only the two tests changed; original assertions and production code stayed. The corrected run passed. The later malformed-name boundary was confirmed using the exact pre-fix candidate production file plus final tests via a Go overlay: both real invalid-directory cases failed. The fixed code rejects them. The negative runner's initial text decoder also rejected the deliberately invalid UTF-8 log; a separate byte audit retained and verified the original two failures.

A separate real two-snapshot negative control then exposed a candidate consumer defect: an older, checksum-valid snapshot index10/term1 contradicted completed FSM index5/term2 after its own log anchor was compacted. The selected index14/term2 chain and all native contents were valid, so the candidate incorrectly succeeded. The new test actually failed against that candidate; the fix orders every known Raft snapshot/FSM/frontier/control anchor, requiring identical terms at identical indexes. The first attempt had not actually compacted the target anchor and failed the fixture prerequisite; it remains archived separately. These are new API candidate iterations, not bugs in a released parent API that did not yet exist.

The first main validation was deliberately interrupted for the UTF-8 review before source changes; its exit1 is not a semantic test FAIL or PASS. SIGINT was sent only to the owned Go job. The possible SIGTERM fallback was not sent because the test PID had already exited. The second main run completed affected normal tests successfully, then was interrupted during race for the term-order review; that partial run is also preserved and is not final qualification. Final gates use a fresh immutable source manifest.

New quorum tests are three actual mTLS Raft Nodes inside one test process. Namespace bbolt/native + placement + writerlease integration is one actual mTLS voter, including real snapshots/compaction, full unchanged contents and structurally valid bad persisted native payloads rejected after restoring live test contents. Existing opt-in real Meta/Data and Auth process fixtures are separate startup/recovery regressions; they do not call this new API automatically. No new benchmark, cross-host, network partition or physical power-loss conclusion is made.

## Remaining work

The original public rollout post-activation exact-inventory readback conflict remains OPEN. Product initdone is distinct from Complete, especially Meta FenceAll/Bind/services initialization. Per-service product-owner capture, a versioned whole-member transition consumer, fixed proof and durable release intent before the first grant, safe partial-grant retries and fenced rollback remain necessary. Formal current old/new performance, online RAID/EC rebuild writes, direct/session remaining gates and physical qualifications remain OPEN. The user benchmark cap applies to each independent matrix, not historical cumulative counts.
