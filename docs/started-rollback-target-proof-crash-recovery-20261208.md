# Started-rollback: coordinator crash after target stop recovers offline (2026-12-08)

## Scope

This record closes one scoped crash window of the real started rollback:

```text
owner_drained checkpoint
-> real target-stop RPC stops all three Meta targets (target-owned stopped markers)
-> coordinator SIGKILL before the target proof / target_stopped checkpoint is published
-> offline recovery reads the exact fence from every stopped target Authority root
-> rebuild stopped-marker completions, post-stop inventory and target proof
-> persist target_stopped
-> started-rollback-control (whole-root copies)
-> three control-only Meta processes elect one leader
-> proof-bound quarantine
-> End -> closed
```

It is same-host, loopback RPC/mTLS with a real product ELF coordinator and
real Meta target processes. It does not qualify cross-physical-host behavior,
power loss, a production operator drain, or formal performance.

The successful lifecycle itself was already recorded in
[started-rollback-full-lifecycle-20261208.md](started-rollback-full-lifecycle-20261208.md).
This record covers only the crash between target stop and checkpoint publish.

## What was actually broken

Four crash attempts with a real product-ELF coordinator exposed real gaps:

1. After all targets stopped, the live Authority endpoint is gone; the old
   target-proof status path failed to connect.
2. Recovery tried to load target completions before the completion inventory
   existed.
3. Recovery validated the proof against the weighted source fence, which does
   not carry the HashiCorp target's operation token.
4. Recovery read exact identical fences from all three stopped target roots and
   rebuilt the stopped markers, inventory and proof, but checkpoint persistence
   reopened the weighted source bbolt and failed with
   `checkpoint source fence digest changed`.

## Fix

- `recoverStartedRollbackTargetProofOffline` (cmd/server) falls back to
  stopped-target recovery when the live Authority status call fails.
- It reads the migration fence from every stopped target Authority root,
  requires all fences to be byte-identical, requires them to carry the
  checkpoint operation token and to hash to the durable intent's source fence
  digest, and refuses recovery unless every target-owned stopped marker exists.
- Inventory and completion reconstruction issue no Stop/Wait RPC.
- `ValidateStartedRollbackProofFromFence` and the `...FromFence` checkpoint
  writers in cmd/cluster validate against the caller-provided stopped-target
  fence provenance instead of reopening the weighted source bbolt.
- The direct `PersistStartedRollbackTargetProofCheckpoint` path is unchanged
  for live operation; offline recovery is a separate, narrow surface that must
  be handed the fence read from every stopped target root.
- No proof is synthesized: the target proof is rebuilt from the same
  completion evidence and must hash to the canonical digest. A different fence,
  operation token, completion inventory or proof digest fails closed.

## Real crash run

```text
host: single AlmaLinux 10.2 linux/amd64, loopback RPC/mTLS
date: 2026-12-08
build: CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
test:  TestMetaInitializationTransitionProductRolloutProcesses
env:   COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1
       COMPACTFS_META_STARTED_ROLLBACK_FULL=1
       CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs
root:  /srv/compactfs-xfs/disk4/mw-startrb-crash5-mOBd5tmP
result: PASS 11.18s
```

Observed evidence:

```text
operation token:                aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
source cut:                     35, term 4
coordinator exit:               Signaled / SIGKILL
checkpoint after kill:          owner_drained (target proof absent)
stopped targets:                3/3 target-owned markers
pre-stop target inventory:      b33b21c2b085eb618b7afbcd3fb5a723563ec03bcb2d302961fb42ddeacb3b62
post-stop target inventory:     2e54332e8f8f63edb2104a80327f974ef3a19253e11c5698d09a4973e374255b
control-only leader:            meta-2, term 5
final checkpoint:               closed
```

`crash4-3QTjgH` reached the same boundary and failed only at checkpoint
persistence before the fence-bound writer; `crash5-mOBd5tmP` passed the whole
recovery.

## Regression tests

New focused tests in
`cmd/cluster/migration_rollout_started_rollback_target_fence_test.go` use a real
HashiCorp-target fixture and rename the weighted source Authority directory away
before recovery:

- advancing only from `owner_drained` against the exact stopped-target fence;
- idempotent retry at `target_stopped`;
- a different fence, operation token, proof or completion inventory fails
  closed without advancing;
- the retained-proof path rebuilds the canonical digest from stopped-target
  completions and refuses drifted evidence.

Commands run:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server -count=1   PASS
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster -run 'StartedRollback' PASS 8.78s
```

## Remaining OPEN

- production operator drain and multiple simultaneous target failures;
- coordinator crash before target markers exist (no stop proof at all);
- cross-host network partition, physical power loss and formal performance;
- HashiCorp Authority remaining production wiring tracked by the acceptance
  matrix.

