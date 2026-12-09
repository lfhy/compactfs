# Reverse native serving and Data readback at retained cut 57

Date: 2026-12-10

## Scope

This record closes R3b for the retained same-host started-rollback fixture: a
HashiCorp control-copy journal is reverse-converted to a weighted Authority,
replayed into fresh native stores, served by real multi-process Meta/Data
binaries, and the target's files are read back byte-for-byte from the copied
Data volumes. It also SIGKILLs two serving coordinators and reads the files
again after each replacement.

It is same-host loopback evidence. It does not cover cross-host, physical power
loss, 24-hour retention, K8s/HSM/remote audit or a production default switch.

## Why the control copy

The quarantined target copy is cut 47. The post-`closed` serving write
(`post-closed-rollback.bin`) is at the control-copy cut 57, where namespace,
placement and writerlease stand at 56/55/57. The reverse primitive accepts that
stopped HashiCorp journal and retires its migration control buckets, so cut 57
is the strongest retained state for readback.

Source:

```text
/srv/compactfs-xfs/disk4/startedrb-source-20261210g.n0bCx0/
  meta-first-start-serving-3010315024/
  started-rollback-control-copies/meta-1/authority/authority.db
cut: last=committed=applied=57
head: 73e239375f48c5718004c28558cbff13
domains: namespace=56 placement=55 writer-lease=57
```

## Operator flow exercised

1. `server migration-authority-reverse prepare` for each of `meta-1..3`, with
   epoch 10, incarnation `reverse-replay`, group `reverse-replay-raft` and the
   same three voters.
2. `server migration-authority-reverse replay-native` for each member. The
   validated genesis is copied to a fresh serving Authority; namespace,
   placement and writerlease replay to the manifest cut.
3. The fixture's `data-1..3` directories are copied. Their authority gates still
   carry epoch 9 / incarnation `generation`, so each Data process starts bound
   to that gate, then the supported product endpoint advances it once to epoch
   10 / `reverse-replay` via `cluster.InstallAuthorityGate` before any epoch-10
   ticket is issued. No gate is hand-edited and no Data object is rewritten.
4. Three weighted Meta processes and three Data processes start with rewritten
   cluster configs: weighted engine, `reverse-replay-raft`, epoch 10, the new
   endpoints, and the original node keys/identities.
5. The client reads back:
   - `authorized-first-start.bin` (8192 bytes, pre-cut baseline),
   - `post-closed-rollback.bin` (16384 bytes, written after checkpoint `closed`).
6. The current leader is SIGKILLed, a replacement starts, the client re-dials
   the new leader and both files are read again. This runs twice.

## Evidence

```text
product binary: 7c717792b16c7e611d47c34edd2eaa4ae37ced0b5b04c0713048d56f352e7188
opt-in test: TestMigrationReverseNativeServingRetainedCut
PASS 4.34s (first run), -count=2 PASS 8.432s
retained artifacts: /srv/compactfs-xfs/disk4/compactfs-reverse-serving-226366683
```

Logs show a three-member leader census before the first readback, then one
active leader after each SIGKILL/restart, with both files read after each
replacement. The fixture source and its Data directories were copied, never
opened for write; all new state was created under the disk4 isolation root.

## Remaining gates

1. Compose migration → HashiCorp serving → started-rollback → reverse →
   weighted serving in one product lifecycle (R4).
2. Cross-host endpoints, physical power loss, 24-hour retention and formal
   performance remain OPEN.
3. The production default stays `weighted-raft`; HashiCorp remains explicit
   opt-in.
