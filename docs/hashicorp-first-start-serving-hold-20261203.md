# HashiCorp first-start product serving hold, 2026-12-03

This change adds a separate, explicitly enabled product admission hold. A first-start Authority may initialize and complete activation while external Meta/Auth business requests remain held. It does **not** repair the existing [real post-activation inventory readback failure](migration-rollout-real-activation-readback-20261203.md), validate a transition proof set, or qualify a complete production conversion.

## Versions and compatibility

| Record | New behavior | Compatibility |
| --- | --- | --- |
| Activation hold v2 | Requires serving protocol v1 and exact `meta` or `auth` scope | Original builder still emits v1; new optional fields are omitted, preserving original canonical bytes/SHA |
| Per-member serving hold v1 | Binds complete canonical restore-sidecar SHA, activation-anchor SHA, member ID and service | Required for every v2 member before start; forbidden with a v1 anchor |
| Per-member serving authorization v1 | Trusted operator's permanent admission to one fixed target | Separate from leader, term, quorum, fencing and writer leases |
| Rollout state v6 | Explicit `hashicorp_first_start_serving_hold:true` and service scope | v1-v5 retain their old lane; resume cannot add/drop/switch the policy |
| Volume, application journal, Raft store, snapshot and activation release/attempt/complete | Unchanged | No data-format migration introduced |

Unknown versions/fields, duplicate keys, noncanonical/trailing JSON, symlinks, oversized records, missing required records and identity/scope drift fail closed. Legacy hold v1 cannot carry serving fields. A surviving sidecar/release/attempt/completion or serving record without its activation anchor fails startup. Required member bindings are validated before Node.Start even after activation completion.

A legacy product gate caches compatibility at construction and performs no request-time filesystem reads. A required gate rereads the fixed anchor/leaf and authorization; deletion or drift rejects requests, including after completion and reopen. Its atomic digest latch detects in-process authorization drift only; it is neither a distributed lock nor a quorum/lease cache. Erasure of **all** evidence together with an entire root is not detectable by these local markers; this change makes no such claim.

## Interfaces and ownership

The public Authority package owns these additional entry points in [hashicorp_first_start_serving.go](../fs/cluster/authority/hashicorp_first_start_serving.go) and [hashicorp_first_start_activation.go](../fs/cluster/authority/hashicorp_first_start_activation.go):

- `BuildHashiCorpFirstStartActivationHoldWithServing(..., now, authorityService)` builds the versioned required anchor.
- `PublishHashiCorpFirstStartServingHold(directory, nodeID, service)` publishes each deterministic leaf.
- `NewHashiCorpFirstStartServingGate(directory, nodeID, service)` returns an owned gate; `Check(ctx)` rejects held, canceled, missing or mismatching evidence.
- `PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(directory, nodeID, service, completionDirectory, transitionProofSetSHA256, authorizedAt)` publishes explicit operator authorization.
- Canonical marshal/load/SHA and evidence-path helpers support strict inspection. `ErrFirstStartServingHeld` identifies an ungranted required target.

Publication uses the existing no-replace, file-Sync and parent-directory-Sync path. Exact retries reuse the original bytes/timestamps. The authorization binds the per-member hold, activation release, completed inventory and an embedded completion from **any member of the same target**; followers need not fabricate local completion or first become leaders. The publisher checks the completion producer's matching sidecar/target/activation chain. The existing completion record has no independent producer ID; its embedded producer declaration remains within the trusted operator's responsibility.

The caller must independently validate the **whole target** transition proof set before invoking the authorization publisher. The API checks digest shape and identity/evidence bindings; it does **not** load or validate proof-set contents. A well-shaped SHA or a completion fixture is not migration proof. No timer, Node.Start, activation callback or existing coordinator proof automatically invokes this publisher. The current coordinator does not publish it.

Authorization is permanent operator permission for this fixed migration target, not a renewable distributed freshness claim. Later leaders can reuse it only through all their original fresh activation/quorum/generation/lease checks. Partial per-member publication can leave some members unavailable; it cannot substitute for quorum or grant a different target. All members must have required holds before any startup.

## Product entry coverage

`files.ServerConfig.RequestAdmission(context.Context, cluster.Principal, method)` is an optional **protocol** policy. It runs before principal refresh, namespace resolution, metadata watchers and `Other`, including maintenance/account/backup methods which may precede the existing Files `Gate`. HTTP transfer invokes it after authenticating a valid transfer ticket and before namespace lookup/backend access; direct Files health uses `http.health`. Nil preserves the original protocol behavior. It never replaces `Gate`, native commit admission or integrity checks.

Meta installs the gate using its actual Authority root/member and `meta` scope. It covers bootstrap control dispatch, the published Files configuration, the whole `/nodes/` handler (Data and compute), Files generation admission and health. Only existing authenticated consensus, migration administration and Data register/heartbeat routes bypass this policy; their original role/identity handlers still apply. The old Data quorum and compute ticket semantics remain. Writer leases, snapshots, compaction, backup, metadata watchers and revocation/account methods are held before side effects.

Auth installs the same policy with `auth` scope before its original `Authority.Check`, including health. Native bootstrap and existing authenticated replication/migration routing retain their roles. Auth migration quiesce needs a narrow private context marker because its native inner gate would otherwise reject authenticated migration administration. Only `authMigrationAdmin` installs that marker; it bypasses only serving policy and unconditionally retains the original Authority admission. Ordinary wire requests and ordinary native Quiesce cannot install it.

FUSE, Afero, NBD and SDK network clients reach the same server-side Files admission. This introduces no `fs/option` storage option or core export dependency. Product supervisors own gates for the Authority lifetime; no new goroutine, file descriptor or transport ownership is introduced by the gate itself.

## Coordinator and operator status

`server migration-rollout --hashicorp-first-start-serving-hold` (TOML `[cluster.migration_rollout].hashicorp_first_start_serving_hold`, default false) requires explicit `--authority-service meta|auth`, fresh member destination/quarantine maps, restore bundle, seed inventory and conversion receipt. The durable state is v6 and status echoes the policy. Before `StartAttempted` and the external Start command, the coordinator publishes and verifies all v2 anchors and all member leaves. Missing-leaf retries are exact and deterministic; dropping the flag while resuming is rejected before lifecycle commands.

This is a staging lane. The current legacy target proof cannot move v6 to `serving`; both state validation and target completion reject that claim. The original exact full-inventory/pre-release/offline/tamper checks are retained, including the already reproduced post-activation failure. There is no CLI auto-authorization or supported full conversion recipe in this step.

Offline rollback for a started required target is explicitly unsupported and rejects **before** rollback intent/state mutation, external argv or root moves. Pre-start rollback also rejects any authorization path in either destination or quarantine, including malformed/symlink paths. Retry through a persisted rollback phase repeats this check. Pending state is never used as proof of zero writes. A future admitted-target rollback needs a new fenced protocol; the legacy completed-runtime rollback lane remains unchanged for legacy state.

## Verification and evidence limits

Artifacts are isolated under `/srv/compactfs-xfs/disk2/cpfs-first-start-serving-hold-20261203-9iw8r9kp`; temporary test paths use `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`. No `/data1`, existing user service or other worktree was modified. The main baseline is `69068d5b`; the separate Authority-engine worktree was read-only and clean at `7dd4e39d`. The host is Linux amd64, Go 1.26.0. All regular commands use `CGO_ENABLED=0 GOWORK=off`; race uses `CGO_ENABLED=1 GOWORK=off`.

New regressions cover canonical v1 compatibility, required bindings after completion/reopen, missing/drift/foreign/mixed/symlink/schema/bounds rejection, explicit matching completion authorization, all-member coordinator staging/retry, durable policy mismatch, forbidden legacy serving claims, rollback refusal before external commands, and CLI prerequisites. Product tests exercise real authenticated RPC, valid-ticket HTTP transfer, Data/compute route and health boundaries. The Auth administration regression uses a real activated weighted singleton, native Auth state and authenticated migration RPC to show that fresh-gate failure cannot install a fence while a valid control call remains reachable under the serving hold.

The first product-focused run failed because its released volume request omitted the required session and returned EINVAL before the original gate. The corrected case supplies a valid session to both held/released requests; the original failure log is preserved as `focused/product-normal-1.log`, followed by normal/race reruns. No test was removed.

The canonical completion and external proof-set digest used by serving-admission tests are explicit fixtures. These tests do **not** execute a complete v2 `MetaServer.Run`/`AuthServer.Run` three-process startup/conversion or verify a real authorized proof set. Existing real-runtime observation and older process evidence retain their separate scopes. This change adds no throughput, formal current/old comparison, cross-host or physical power-loss qualification.

The machine-readable [verification record](hashicorp-first-start-serving-hold-20261203.json) binds the exact Go/module input manifest, affected normal/race, repository test, vet and pure trimpath build logs and resulting binary.


Final main-source verification (all 1596 Go/module inputs unchanged through the five commands; 1577 baseline inputs unchanged, 10 modified and 9 added):

| Gate | Exit | Wall seconds |
| --- | --- | --- |
| affected-normal | 0 | 271.450 |
| affected-race | 0 | 576.998 |
| repository | 0 | 17.249 |
| vet | 0 | 1.522 |
| build | 0 | 3.806 |

Source manifest SHA-256: `acf5e3157dd9dba837a05650e47a8cce0b5f673d4341198734acadb573b32f7b`. Built binary SHA-256: `0972bb0011b759ff65d4e8044b959c4ad727ca3237f7037a151d0bbd4e7c4075`. These are correctness/build timings, not performance benchmark results.

## Remaining implementation

The actual activation/readback conflict remains OPEN. Next implement owner-produced versioned initialization transitions using `ObserveHashiCorp`, with exact permitted Raft/FSM/native and real Meta `FenceAll`/`BindAuthorityIdentity` or Auth bootstrap effects, not a callback-only/no-op receipt. Preserve the complete original pre-start inventory and rollback/tamper lane.

The coordinator must validate the complete per-target proof set and persist an authorization-release intent **before** publishing any operator grant. Retry after partial release must use that persisted validated set; already admitted nodes may have accepted writes or elected another leader, so replaying an old exact live-cut check is invalid. Complete the actual product three-process held→initialized→authorized→failover→minority-refusal regression and a separately fenced rollback rehearsal. Cross-physical-host and physical-power-loss evidence remain external requirements.

The next real Auth startup test can reuse the weighted source/image/seed assembly in `cmd/auth/native_snapshot_process_linux_test.go` and the actual `AuthServer.Run` child helper in `cmd/auth/hashicorp_network_netns_linux_test.go`. The former's native-snapshot child opens Authority directly and does not qualify product installation. Its existing fence helper also declares a weighted destination, so a new explicit cross-engine fence case is required; preserve the older case. Product Run binds its own Raft listener, so release any test-owned reservation before startup. Wait on `/replicaz` and genuine completion while held instead of using the health-based leader waiter. Keep any external proof-set fixture explicit even when exercising a real startup and operator grant.
