# HashiCorp Raft mTLS certificate hot rotation kernel — 2026-12-09

Status: scoped PASS. This is a same-host loopback mTLS gate with both an
in-process three-Node cluster and a real three-child-process extension using
SIGKILL. It is not cross-host, power-loss, 24-hour or formal-performance
evidence.

## Problem

The HashiCorp Raft transport previously held one static `tls.Certificate` in
both server and client TLS configs, embedded exactly one fingerprint in the
local transport hello, and stored one pinned fingerprint per member. The
membership plan v1 likewise allowed one `PeerCertificates` fingerprint per
member. Replacing a leaf therefore required stopping every voter, which is not
a production certificate-rotation path.

## Membership plan v2

`utils/hashicorpraft/membership.go` now accepts version 1 and version 2 plans:

- v1 keeps its existing `PeerCertificates map[string]string` field and canonical
  bytes. A v1 file without that field retains the legacy static behavior.
- v2 adds `PeerCertificateSets map[string][]string` (`peer_certificate_sets`).
  `PeerCertificates` must be empty. Every member must have a non-empty set of
  lowercase, sorted, duplicate-free SHA-256 fingerprints. One fingerprint may
  not be shared by two members.
- The canonical digest covers the version, member set, identities and pin sets.
  A modified set without a recomputed digest is rejected.
- `BuildMembershipPlanWithCertificateSets` builds a normalized v2 plan.
- A v1→v2 successor must retain the old v1 fingerprint inside the new set; a
  v2→v2 successor must retain at least one previous fingerprint per existing
  member. That is the enforced old+new window and prevents a direct
  old→unrelated-new jump. v1→v1 behavior is unchanged.
- Loading still rejects unknown JSON fields, trailing data and non-canonical
  bytes. v1 with `peer_certificate_sets`, v2 with `peer_certificates`, missing
  members, empty sets, duplicates and malformed fingerprints are rejected.

## Atomic transport certificate swap

`utils/hashicorpraft/transport.go` replaces the static certificate and static
hello with one `atomic.Pointer[localTLSIdentity]` snapshot containing the leaf,
its fingerprint and the encoded transport hello.

- The server TLS `GetCertificate` and client TLS `GetClientCertificate`
  callbacks read the same atomic snapshot.
- Each incoming/outgoing handshake captures one identity snapshot and uses that
  same snapshot for both its TLS callback and `CertFingerprint` hello.
- Installing a local certificate validates the certificate/private-key match,
  requires the live v2 plan (exact digest and pin table), and requires the
  local member set to contain both the running fingerprint and the replacement
  fingerprint. The swap is one atomic store.
- The pinned table is now `map[string]map[string]struct{}`. `verifyPeer` accepts
  any fingerprint in the claimed member's set and still rejects a fingerprint
  shared by two members.
- `SecureTransport.PeerCertificateSets` is the direct-config equivalent; both
  pin forms may not be populated at once. Startup assembly maps a v2 plan's
  sets into this field.

## Node API and ordering

`Node.InstallLocalCertificate(ctx, cert, plan)` is the kernel entry point. The
required sequence is:

1. publish a v2 plan whose local member set contains the running and new leaf;
2. install that exact plan on every current voter with
   `InstallMembershipPlan`;
3. call `InstallLocalCertificate` on each node.

Refusals wrap `ErrCertificateRotation` and one of
`ErrCertificatePlanMismatch`, `ErrCertificateNotPinned` or
`ErrCertificateMaterial`. The plan must equal the live plan digest. The old
certificate remains usable until a later plan removes its pin; a final plan
with only the new fingerprint closes that window. `InstallMembershipPlan` keeps
its v1 behavior.

Startup assembly (`cmd/cluster`) now consumes v2 plan sets, so a v2
`membership-plan.json` can boot the product path. Runtime admin RPC/CLI that
accepts an operator-supplied leaf and stages v2 plans is not included in this
commit; it is the next independent step.

## Operator plan authoring

`compactfs server membership-plan` now accepts
`--peer-certificate-sets <json-file>`, a strict bounded JSON object that maps
every planned member ID to its old+new fingerprint array. It selects the
version 2 builder and is mutually exclusive with `--peer-certificates`.
`TestMembershipPlanCommandPublishesRevisionChain` covers v1 -> v2 old+new,
v2 -> new-only closure, identity preservation, and rejection of a v2 successor
without the overlap file. This is plan authoring only: it does not open Raft,
install a plan, or touch a running process. The runtime admin RPC and
real-process certificate drill remain the next step.

The runtime half now exists in
[hashicorp-certificate-rotation-operations-20261209.md](hashicorp-certificate-rotation-operations-20261209.md):
admin-only `authority.membership.certificate` and the per-node
`server membership-certificate` CLI install a new leaf only against the exact
live version 2 plan, verify CA-chain trust and return the active fingerprint.
The real four-Meta/three-Data product lifecycle with a leader SIGKILL and
new-only restart passed twice (`8.53s`, `9.81s`).

## Real in-process mTLS test

`TestHashicorpRaftCertificateRotationInProcess` starts three real `Node`
instances over loopback mutual TLS with distinct old leaves and a v1 plan,
commits a baseline, installs a v2 dual-pin plan on all three, and rotates all
three leaves concurrently while the leader commits 20 proposals. It then
verifies:

- all 20 proposals apply on all three FSMs during rotation;
- all three active local fingerprints are the new leaves;
- an old client certificate is still accepted while the dual-pin plan is live;
- after a hard-stop of the current leader (listener/transport closed and Raft
  stopped without leadership transfer), the two survivors elect a new leader
  and commit/applied state continues;
- after a v2 plan with only the new pins, a real TLS dial using an old client
  certificate and old `CertFingerprint` hello is rejected with
  `ErrTransportIdentity`, while a new-certificate dial succeeds and a further
  proposal commits on both survivors.

The leader stop in the in-process test is an in-process transport/Raft
hard-stop, not an OS SIGKILL, because all three Nodes share the test process.
`TestHashicorpRaftCertificateRotationProcessSIGKILL` closes that gap: three real
child processes run mutual-TLS Raft on loopback with distinct old leaves and a
v1 plan. The parent installs the dual-pin v2 plan on every child, then each
child installs its new leaf through a file-backed helper command while commits
continue. It verifies the child server presents the new leaf, sends the current
leader a real `SIGKILL`, requires a survivor to win a new term and commit, then
installs the new-only v3 plan on both survivors. A real old-certificate
TCP/TLS/hello dial is rejected with `ErrTransportIdentity`; a new-certificate
dial is accepted and a final proposal commits on both survivors.

Unit coverage includes v1 read/round-trip, v1→v2 upgrade, v2 canonical
reload/publish, missing/empty/duplicate/invalid/unsorted sets, unknown fields,
non-canonical JSON, cross-member duplicate pins, and the Node error classes.

## Commands and results

Evidence roots:
`/srv/compactfs-xfs/disk4/cpfs-certrotate-20261209.zRvwJj` (first focused run)
and `/srv/compactfs-xfs/disk4/cr20261209` (final focused, full, vet and build
runs). Final logs: `focused-count3-3.log`, `focused-race-3.log`,
`hashicorpraft-package-2.log`, `full-test-5.log`, `vet-4.log` and
`build-final.log`.

All test `TMPDIR` values point at a short isolated directory below
`/srv/compactfs-xfs/disk4`; long paths exceed the Linux unix-socket limit.

- Focused normal `-count=3`:
  `go test ./utils/hashicorpraft -run 'TestHashicorpRaftCertificateRotationInProcess|TestHashicorpRaftCertificateRotationProcessSIGKILL|TestNodeInstallLocalCertificateErrorClassification|TestMembershipPlanV2|TestSecureTransportCertificateSets' -count=3 -v`
  → PASS 7.422s package. Process SIGKILL test 1.38/1.46s; in-process rotation
  0.88s.
- Focused race:
  `CGO_ENABLED=1 go test -race ./utils/hashicorpraft -run '...same...' -count=1 -v`
  → PASS 3.485s package; process SIGKILL test passed inside the focused race
  run.
- Full `utils/hashicorpraft` normal → PASS 14.985s in the final `-count=1`
  repository pass (an earlier clean run was 14.749s).
- `cmd/cluster` v2 startup assembly
  `TestAuthorityConfigCheckedLoadsV2CertificateSets` → PASS 0.067s.
- Repository gates: `CGO_ENABLED=0 GOWORK=off go test -count=1 ./...` PASS
  (about 3 minutes, all packages fresh), `go vet ./...` PASS (3.657s),
  `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` PASS with
  SHA-256 `8790a1f3d908bb0708c430b9d84de31a81c25980864cd6f40bc3689bb07051bb`.
  Exact final log paths and commit SHA are recorded in the commit report; the
  first repository run hit an unrelated pre-existing port-reservation flake in
  `TestHashicorpRaftThreeProcessFailoverAndCatchup` (that test passed standalone
  `-count=3` and every clean rerun passed the full repository).

## OPEN

- Cross-host, physical power loss and 24-hour retention. The real SIGKILL here
  is a same-host loopback child process, not a cross-host or power-loss test.
- Formal throughput/latency qualification (no performance claim).
- A real product multi-process lifecycle using an operator-facing admin RPC/CLI
  to stage a v2 plan and install a leaf from operator files; this commit
  exposes the Node kernel, v2 startup assembly and test-helper process control
  only.
- TLS session resumption/connection-draining policy for very long-lived Raft
  connections, and operator audit/two-person approval.
- Migration/target-manifest tooling that emits v2 certificate sets; current
  membership-plan CLI still emits v1 plans.
