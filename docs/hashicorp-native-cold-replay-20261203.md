# HashiCorp Authority native cold replay, 2026-12-03

Status: scoped recovery implementation and final main verification PASS. Full
production migration, operator transition and physical qualifications remain OPEN.

The actual first-start Meta process fixture exposed a cold restart failure after
successful backend-durable writes and failover. A reopened namespace had applied
sequence 20 while the original converted seed snapshot described namespace
sequence 4. Its process-local restore receipt was correctly absent in the new
process, so startup failed with `engine applied 20 is beyond unverified cut 4`.
The original three-Meta/three-Data fixture, its failed child log and every
subsequent recovery assertion are retained. The test does not replace the old
snapshot, erase the native state or refresh an expected digest to obtain PASS.

An independent real single-voter, three-domain regression on parent `88ef49b6`
reproduces the same defect with both bbolt and native namespace engines:
`engine applied 8 is beyond unverified cut 4`. Its original compile/run logs,
source manifest and ELF are retained under
`/srv/compactfs-xfs/disk2/cpfs-native-cold-replay-20261203`.

## Recovery boundary

The new production startup path verifies the complete persisted application
journal and original snapshot prefix before any SnapshotParticipant.Restore. It
reads the exact retained Raft interval through the handle already owned by
`Node.Start`, checks it against the durable FSM frontier and binds each committed
domain tail to the exact incoming image. This local, revocable callback scope
is not a commit certificate, lease, leader authorization or serving permission.

Each native participant independently reconstructs the snapshot plus that tail
in private storage or RAM and compares its complete current logical state.
Namespace and placement retain their original apply and synchronization paths;
writerlease compares the complete lease, event epoch and fence image. Auth
requires its own complete-content consumer because bypassing its old duplicate
Apply would otherwise omit the last-mutation hash check. The active databases
are not rewound or populated from an unverified ahead watermark.

Auth compares exact four-table key sets and all fixed-schema record fields,
including secrets, retired credentials, recovery audit, revocations and applied
mutation sequence/hash. Gob type identifiers are process-global and map order
also changes physical encoding, so raw Gob bytes are not a stable content
fingerprint across independent processes. Complete typed equality applies to
every table; it does not omit fields or replace the original snapshot/command
payloads and hashes. Expiry-dependent lookup indexes are derived state;
persisted expiry fields remain part of the full comparison.

After successful native verification, startup retains the original durable
Authority journal, application cut and FSM watermark. Rewinding only Authority
to the old snapshot would introduce another crash window: a SIGKILL before Raft
replays the tail would discard the history needed to prove the already-ahead
native databases on the next open. The isolated unsafe-rewind negative control
actually changes that cut and fails the crash regression; it is not production
code or a runtime option.

Retained migration control logs also need full chain validation. A legitimate
snapshot, install-fence, clear-fence and ordinary-write sequence must reopen
without treating the historical install as the final clear marker. Any special
duplicate permission must be bound to the verified record's index, term, kind
and payload, and must not authorize an unrelated control command.
The permit expires at the original durable FSM frontier, on any Apply/Restore
failure, on a new Restore, failed Start or Close. Successful older callbacks
retain it only until catch-up. Legacy clear-only commands remain legal; the verifier
must reproduce existing control semantics instead of inventing a requirement
that every clear have a preceding install.

Snapshot capture additionally checks the callback FSM's last **completed**
Apply/Restore position. Raft's dispatch counter can run ahead of the callback;
using it could put the retained newer application state inside an older Raft
snapshot envelope before catch-up. The new private capture context supplies the
completed frontier, expires on return and grants no consensus authority.

Engine-neutral legacy FSM hook fixtures retain their original prefix-restore
contract. They cannot mint the production startup capability. Normal runtime
InstallSnapshot cannot use cold-start permission to roll an active process
backward. Existing exact-cut comparisons remain in force.
The existing early refusal of an active fence against an older unfenced
snapshot also remains; this step does not qualify every fenced cold-open
history. Native reconciliation may run before the snapshot Restore callback;
the new proof does not claim to precede every native operation during Start.

The selected retained interval is currently bounded to 65,536 Raft records and
64 MiB of stored key/value bytes; the complete application journal uses the
existing 1 GiB snapshot bound. Missing, compacted, corrupt or oversized retained
history fails closed. This is not arbitrary-size streaming recovery or an
automatic repair procedure for an already damaged database. Native snapshot
bounds remain unchanged, including Auth's existing 32 MiB limit.

## Additive local interfaces

| Owner | Interface | Boundary |
| --- | --- | --- |
| `utils/raftstore` | `Store.RangeLogs(ctx, first, last, limits)` | Inclusive continuous interval in one read transaction; at most 65,536 records and 64 MiB of stored key/value bytes, charged before decoding; owned output, nil on error. Does not establish commit, snapshot coverage or quorum. |
| `utils/hashicorpraft` | `StartupReplayLogs(ctx, first, last, limits)` | Only synchronous startup Restore can borrow the already-owned store handle; revoked before Start returns and before error cleanup. |
| `utils/hashicorpraft` | `CapturedFSMPosition(ctx)` | Immutable completed Apply/Restore frontier only during synchronous Capture; plain or expired contexts have no value. |
| `fs/cluster/authority` | `SnapshotStartupReplay(ctx, image)` | Owned domain tail bound to the exact domain/version/applied/payload; only complete native reconstruction can consume it as ahead-state verification. |

These are local Go interfaces. No distributed wire interface, CLI/TOML option,
volume format, snapshot version, persisted marker format, consensus quorum,
RF3 receipt, lease/fencing rule or acknowledgement boundary changes. Local
mutexes protect callback lifetimes and owned observations only. They do not
provide distributed agreement.

The implementation is owned by [Authority replay](../fs/cluster/authority/snapshot_startup_replay.go),
[FSM integration](../fs/cluster/authority/raft_fsm.go),
[namespace](../fs/replica/engine_snapshot_startup.go),
[placement](../fs/cluster/placement/snapshot_participant.go),
[writerlease](../fs/cluster/writerlease/snapshot.go) and
[Auth](../fs/cluster/auth/authority_snapshot_startup.go). The lower-level
[store interval](../utils/raftstore/range_logs.go),
[startup handle scope](../utils/hashicorpraft/startup_replay.go) and
[completed capture position](../utils/hashicorpraft/capture_position.go) do not
import application participants.

## Operation

The existing explicit HashiCorp startup path selects this recovery lane
automatically; the default engine remains unchanged and there is no new repair
flag. Preserve each complete Authority directory, Raft logs/snapshots, native
databases and first-start sidecars as one recovery set. Do not replace a seed,
erase an ahead native database, clear a fence or issue serving authorization
merely to bypass a failed proof. Missing, oversized or inconsistent history
remains an offline diagnosis/recovery boundary. Existing product holds, fresh
quorum activation and operator authorization still apply after successful
native verification. Full deployment/rollback qualification remains governed
by the [acceptance matrix](multiwriter-acceptance-matrix.md) and
[actual environment](multiwriter-environment.md).

## Evidence and remaining work

Seven affected packages passed fourteen exact-ELF focused normal/race runs on
the final production code. Subsequent compatibility changes affect only four
test files; the final full nine-package normal/race gates cover their final
source as well. Three older Authority process regressions additionally pass
with strict child exit/race/join checks. Original failures, intermediate passes
and compile-harness errors remain separately recorded. Complete argv, flags,
source/ELF/log hashes and exits are in the [JSON](hashicorp-native-cold-replay-20261203.json).

The unchanged original actual Meta test passes normal7.034s/race15.431s with
three MetaServer.Run and three RF3 Data processes, pinned mTLS, first-start
holds and explicit fixture-digest operator grants. Each run joins eight
children, independently rebinds nine ports and finds no owned ELF or race
report. Its old-leader cold restart and final recovery assertions are retained.
These runs bind parent88ef49b6 plus the core v2 overlay and one Meta test
(1616 inputs); all production Go and modules equal the final core. Four
test-only changes mean its full manifest is **not** the final main manifest.
Integration and final committed-parent binding of that isolated Meta test
remain a separate qualification step.

The first full affected-package gate failed on three older Authority process
fixtures whose synthetic Restore unconditionally rewound native state, and on
two Auth process expectations that required the old Authority-only rewind or
its earlier error text. These failures are retained. The fixture consumes the
same owner-bound history and compares its complete persistent map; the Auth
tests retain the corruption injection and require the precise complete-content
rejection, full native preservation and complete held-follower Authority cut.
No production validation is relaxed and no original recovery assertion is
removed.

All runtime and temporary paths are owned directories on disk2. Normal Go uses
`CGO_ENABLED=0 GOWORK=off`; race uses `CGO_ENABLED=1 GOWORK=off`. No `/data1`
content or user service is touched. The other Authority worktree is read-only.
The same-host process SIGKILL experiment is not physical power-loss evidence.

This recovery fix adds no throughput result. The independent benchmark-matrix
cap remains 1,000,000 file objects/operation records, with a declared complete
budget before execution. The verified whole-target activation transition,
original coordinator post-confirm inventory failure, release-intent consumer,
admitted-target fenced rollback, formal current old/new comparison,
cross-physical-host and physical power-loss qualifications remain OPEN.

## Final main-source verification

All1616 Go/module inputs, including nested modules, stayed unchanged throughout
the five gates:1585 parent inputs unchanged,12 modified and19 new. No original
input is missing. Some normal/repository package results reuse valid Go test
caches; exact-ELF focused and actual process runs retain their independent
execution evidence.

| Gate | Exit | Wall seconds |
| --- | --- | --- |
| affected-normal | 0 | 100.708 |
| affected-race | 0 | 290.556 |
| repository | 0 | 114.614 |
| vet | 0 | 1.565 |
| build | 0 | 4.177 |

Final main source-manifest SHA-256: `e3e418f9c8c7a14d58635cb3cdcb93fd89a94a2e72271ed2ebe46a71d225ce2e`.
Binary SHA-256: `c174c74531a260ee93fff6e72b5f4373c7db9378d19e15dcaec4678f5b2c773b`.
These verification timings are not throughput results. The pre-commit binary
uses the listed parent plus frozen Go changes; post-commit source identity is
recorded in the owned artifact without rewriting the build provenance.
