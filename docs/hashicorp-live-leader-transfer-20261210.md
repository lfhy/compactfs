# HashiCorp live-leader transfer and self-removal

Date: 2026-12-10
Scope: scoped mechanism and same-host real-process gate, not production cutover qualification

## Problem

The existing four-Meta HashiCorp lifecycle could remove a follower, but the
fixture intentionally stopped the process when it happened to be leader. A
production decommission cannot stop the leader and claim the ordinary operator
sequence worked: the new leader must be selected first, survivors must install
the successor plan, and only then may the removed server be stopped.

The previous retained test run also exposed a fixture defect: a Raft address
chosen by probing port zero (`37491` in the failing run) was claimed by another
loopback connection after the probe listener closed. The member then failed at
startup with `bind: address already in use`. That was not a consensus failure,
but it made a real lifecycle gate unreliable.

## Implementation

- `utils/hashicorpraft.Node.TransferLeadership(ctx, id)` validates the target
  against the live membership plan, rejects the local node and unknown members,
  calls upstream `LeadershipTransferToServer`, and waits until the reported
  leader is the requested target and the local node is no longer Leader. An
  RPC transport error is not treated as success; the observed ownership state
  is the success condition.
- `fs/cluster/authority.Authority.TransferHashiCorpLeadership` exposes that
  primitive to the authenticated Meta admin path.
- `authority.membership.transfer` is an admin-only RPC bound to a one-use
  two-principal approval token for the exact member ID. It is included in the
  high-risk admin audit method set.
- The real-process gate now transfers leadership to meta-3, installs plan
  revision 2 on the three survivors, transfers leadership away from the live
  leader meta-3, submits `RemoveServer(meta-3)` through the successor leader,
  and verifies the old process no longer reports itself as leader. It then
  continues through write/read, leader SIGKILL/restart, certificate rotation,
  new-only pins, another leader kill/restart, and final membership checks.
- Process fixtures use the shared non-ephemeral owned-port allocator. The
  allocator holds a test-level claim and probes bindability in the
  `20000..29999` range instead of using the ephemeral probe-close-rebind
  pattern.

The transfer does not alter membership by itself. The Raft configuration log
remains the sole membership truth, and plan installation remains authorization
for which configuration transitions may be committed.

## Evidence

Commands:

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft \
  -run '^TestLeadershipTransferToPlannedVoter$' -count=1
```

PASS, 0.158 s. The test covers local-target and unplanned-target refusal plus a
real three-node transfer followed by a committed proposal on the new leader.

```bash
COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 \
CPFS_META_MEMBERSHIP_APPROVAL=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_MEMBERSHIP_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=1 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpMembershipRealProcess$' -count=3 -timeout=15m
```

PASS, package time 35.034 s. This is real CGO race instrumentation around real
product subprocesses; the product binary itself is built with `CGO_ENABLED=0`.

Retained one-run evidence:

- ELF SHA-256:
  `29efc34b8f06530470c7634ba9870d5a1a059de60f126f08761ebbdb64eee830`
- root:
  `/srv/compactfs-xfs/disk4/hashicorp-transfer-20261210/compactfs-hashicorp-membership-3014891121`
- run time: 10.71 s
- audit after the full lifecycle:
  approve 34, plan 9, add 1, transfer 2, remove 1, certificate 3
- the former live leader did not retain leadership after the first transfer;
  meta-3 became leader through the authenticated transfer RPC, then the
  successor leader committed `RemoveServer(meta-3)`.
- four Meta plus three RF3 Data processes continued to write/read after removal,
  leader SIGKILL/restart, certificate rotation, and new-only pin publication.

## Boundary

This is same-host loopback with real product processes. It is not a
cross-physical-machine, power-loss, Kubernetes/operator, HSM/remote-audit, 24 h,
or formal performance qualification. The production default is still weighted;
a production HashiCorp cutover and rollback rehearsal remain OPEN.
