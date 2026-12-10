# Current-head five-track revalidation — 2026-12-11

## Identity and environment

- HEAD: `0dd7441f` (`test(server): bind direct session soak to binary sha`).
- Product ELF: `/root/compactfs/bin/compactfs`, SHA-256
  `48488bfe7e92b6b51e6f035d7396f3290fdc141aa26c8a649bdd499ff942a826`,
  built with `CGO_ENABLED=0 GOWORK=off go build -trimpath`.
- Evidence root:
  `/srv/compactfs-xfs/disk4/mw-current-head-reval-20261211.UrEC3a`.
- Host: single-host AlmaLinux/linux-amd64, loopback only. No `/data1` access,
  no user service stopped or deleted.

This record binds the existing scoped gates to the current HEAD. It does not add
cross-host, physical-power-loss, 24h or formal-performance qualification.

## 1. HashiCorp three-voter supervisor + leader SIGKILL

```text
COMPACTFS_META_HASHICORP_VOTER_SUPERVISOR_PROCESS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
... go test ./cmd/server \
  -run '^TestMetaHashiCorpThreeVoterSupervisorRealProcess$' -count=1 -v
--- PASS: TestMetaHashiCorpThreeVoterSupervisorRealProcess (8.69s)
```

- Three HashiCorp Meta voters, each owned by one production
  `supervise-hashicorp`; three RF3 Data processes.
- Initial leader `meta-1` term 2, applied 6; three owned children
  `1933403/1933406/1933408`.
- SIGKILL of leader child `1933403`: survivor `meta-2` elected term 3;
  `meta-1` supervisor restarted same identity as child `1933562` and rejoined
  as follower term 3 applied 12.
- Pre-kill readback and new write succeeded; SIGTERM of all supervisors released
  every HTTP and HashiCorp port.
- Retained root:
  `/srv/compactfs-xfs/disk4/compactfs-hashicorp-voter-supervisor-2191137110`.

## 2. Six-member started-rollback with reverse→weighted

```text
COMPACTFS_META_MIGRATED_SIX_MEMBER_STARTED_ROLLBACK=1 \
COMPACTFS_META_FIRST_START_SERVING_ROOT=<evidence root> \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_STARTED_ROLLBACK_REVERSE=1 \
go test ./cmd/server \
  -run '^TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses$' -count=1 -v
--- PASS: TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses (18.68s)
```

The run used live plan
`4ac297d7c36115d1d43eeb830efcb9c223d5d726c13e114b59ac0d8fc262eafc` with
six effective voters `meta-1..meta-6`. Observed lifecycle:

- three authenticated AddVoter operations; warm add 1.2947s and cold restart
  1.3457s; cold leader `meta-5`;
- started-rollback fence+begin at cut 47 term 4, owner proof
  `db31e1a0...`, target inventory `e0300d64...`;
- SIGKILL after only `meta-1` target stopped; resumed coordinator recovered
  from the stopped marker and stopped the other five; second SIGKILL before
  target proof; owner-proof retry was an offline no-op;
- six target-stop RPCs and proof inventory `44b7bbea...`;
- six whole-root control copies; six control-only processes elected
  `meta-6` term 5;
- quarantine moved all six stopped roots; End reached `closed`;
- post-closed recovery served from control roots at `meta-5` term 6 cut 51;
  pre-cut reads and a new write succeeded; ended token absent;
- fenced weighted source stayed byte-identical at cut 6;
- stopped HashiCorp control members agreed at cut 57, head `ab249754...`,
  epoch 9, domains `namespace:56 placement:55 writer-lease:57`;
- reverse replay and Data gate advancement produced weighted serving; after
  SIGKILL of `meta-2`, new leader `meta-4` term 3 cut 71 epoch 10 read the
  three reverse files.

Evidence:
`meta-first-start-serving-2385970399/migrated-addvoter-started-rollback-evidence.json`.

## 3. RAID/EC real dm EIO during rebuild writes

```text
CPFS_ARRAY_DM_ROOT=<evidence root>/raidec \
go test ./fs/backend -run '^TestArrayRebuildDMIOErrorDuringWrite$' -count=1 -v
--- PASS: TestArrayRebuildDMIOErrorDuringWrite (0.83s)
```

- RAID10: `selected=6 independent=6 failed_closed=6 successful=6`.
- EC(k4,m2): `selected=6 independent=0 failed_closed=6 successful=0`.
- Real loop+dm+ext4 `error` table was installed after replacement-superblock
  initialization; selected writes failed closed with no record, independent
  RAID10 writes succeeded and read back after linear restore/e2fsck/remount,
  and the sidecar resumed to `complete/Failed=0`.
- A first invocation failed before running because the evidence directory did
  not exist; the directory was created and the run above is the counted pass.
- Retained roots:
  `array-rebuild-dmio-raid10-3287258213`, `array-rebuild-dmio-ec-3719662383`.

## 4. Direct/session supervisor/fence/reconnect

```text
CPFS_SUPERVISOR_BINARY=/root/compactfs/bin/compactfs \
CPFS_SUPERVISOR_BINARY_SHA256=48488bfe... \
go test ./cmd/server \
  -run '^TestMetaSupervisorRealFenceReplacementAndClientReconnect$' -count=3 -v
--- PASS: (2.74s / 2.72s / 2.54s)
ok  github.com/lfhy/compactfs/cmd/server 8.029s
```

Each round logged the exact binary SHA before starting, killed the real
supervisor/primary, required owned-child exit and durable promotion, kept
serving gated until readiness, reauthenticated the client, read the confirmed
bytes, wrote through the replacement and checked `AuthEpoch=2`/leader.

The reconnect ESTALE regression also passed three times:

```text
go test ./fs/cluster/files \
  -run '^TestDirectReconnectRejectsStaleHandleAndOrphanPublish$' -count=3 -v
--- PASS: 3/3, ok 0.079s
```

## Boundaries

- Same-host loopback, real child/process SIGKILL, and real dm EIO only.
- Not cross-host, physical power loss, torn write, 24h, K8s/operator,
  HSM/KMS, remote audit, or formal performance.
- Production default remains weighted.

