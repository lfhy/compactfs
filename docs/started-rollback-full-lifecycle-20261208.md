# Started-rollback full product lifecycle reaches `closed` (2026-12-08)

## Scope

This record closes one scoped row: the real product ELF chain

```text
prepare -> owner_drained
target-stop RPC x3 -> target_stopped + target proof
started-rollback-control (whole-root copies)
three control-only Meta processes -> one ready leader
started-rollback-quarantine (proof-bound, control-bound)
started-rollback-end -> hold_ended -> closed
```

It does **not** qualify cross-physical-host behavior, power loss, a production
operator drain, or formal performance.

## Implementation

- `fs/cluster/authority.Config.ControlOnly` opens an exact stopped Authority
  copy only far enough to observe and complete a durable migration hold.
  Control-only refuses every domain registration, still verifies durable native
  journal sequence/hash/watermarks, refuses an unapplied committed tail, and
  requires the HashiCorp engine.
- `server meta --authority-control-only` binds that mode to the control HTTP
  surface (`/v1/control`, `/replicaz`, `/healthz`) and never opens native
  metadata, placement, Files or writer leases.
- The target proof publishes the exact aggregate post-stop inventory digest.
  `started-rollback-control` copies each complete Authority root (journal,
  target manifest and `hashicorp/`) to a retained control root, verifies the
  copy reproduces the proved digest, and publishes a v2 manifest.
- Quarantine runs on the copied control cluster and moves the stopped original
  roots to their configured quarantine paths after re-inspecting them against
  the proof-bound digest.
- `Status()` no longer re-reads the abandoned initialization intent from target
  roots once a durable started rollback has `HoldStarted`. Without that gate a
  successful quarantine made the trailing status report fail with
  `source state for "meta-1" is not a regular directory`. The gate is narrow:
  the same state without `HoldStarted` still fails the intent check.

## Real run

```text
host: single AlmaLinux 10.2 linux/amd64, loopback RPC/mTLS
Go: go1.26.0 (module minimum 1.25)
build: CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
binary SHA-256: aa7b03f5bb2f5be9a6d54218f97eb501b749289ab241c9851edf9698adca7296
root: /srv/compactfs-xfs/disk4/rollout-full-1796714870/meta-initialization-rollout-1014298531
test: TestMetaInitializationTransitionProductRolloutProcesses PASS 11.67s
```

Observed identities:

```text
pre-stop target inventory: 50844545642b841875f2f7450f3315956bf4b5b7248cad52ad0e9f78f75b367d
post-stop target inventory: 70ed6610a7a2ec0159c2f1f72bce2f283cccb4dc3c49b548b890e00b1ae65462
target proof SHA-256:        2f439cb06bfc51367a6c335184925a977070075cf2cfe9c9d90bb7ec47f02b19
control-only leader:         meta-1 term=5
final checkpoint:            closed, completed meta-1/meta-2/meta-3
checkpoint SHA-256:          653532534df44b7557fbb94e6a280a457a1102efc397e660a1d14e406fd7dc62
control manifest SHA-256:    0ec4e5ce52b583041bb2476788128d8289e6a27bcf2190adfdab5dd0260d555b
```

The test also verifies that copying did not change the stopped originals, that
quarantine preserves their complete byte tree, that all three control-only
members stay alive through End, and that no serving `Active` state exists.

## Remaining OPEN

- Cross-physical-host target stop, control cluster and quarantine.
- Physical power loss at every lifecycle boundary.
- A production operator drain rather than the explicit fixture quiesce.
- Four-node/multiple-failure and split-brain scenarios beyond the three-process
  control topology.
- Formal performance qualification; the 1M-record benchmark row is separate.

