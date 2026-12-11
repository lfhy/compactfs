# Current-HEAD HashiCorp production switch and started-rollback regression

Date: 2026-12-11

## Identity and scope

- HEAD: `3679f31d9e42` (`test(backend): sustain writes through rebuild dm-error`).
- Evidence root:
  `/srv/compactfs-xfs/disk4/mw-p1-regression-3679f31d-ZaDJ9i`.
- Product ELF: `compactfs`, SHA-256
  `0ccc1f6ee003618ab48853651d0465cf50266ba0f40f96e0ce42a17fe9aa2994`.
  `go version -m` reports module version
  `v0.0.0-20261211023847-3679f31d9e42`.
- Test ELF: `server.test`, SHA-256
  `b3e5b8e85484e4e9903daef5f66ecb4abd14f222e12bb9c0ecfacab090f63ca6`.
- Host: one AlmaLinux/linux-amd64 host, loopback only. No `/data1` access;
  no user service was stopped or changed.

The lane binds the existing scoped production-switch and started-rollback
regressions to the exact current-HEAD binaries. It does not establish a
cross-host deployment, physical power loss, 24-hour retention, Kubernetes,
HSM/KMS, remote audit or formal performance.

## 1. HashiCorp three-voter supervised leader kill

Command shape:

```text
COMPACTFS_META_HASHICORP_VOTER_SUPERVISOR_PROCESS=1
CPFS_META_RESTART_BINARY=<evidence>/compactfs
CPFS_META_HASHICORP_VOTER_SUPERVISOR_WORK_ROOT=<evidence>/hashicorp-work
TMPDIR=<evidence>/hashicorp-tmp
<evidence>/server.test \
  -test.run '^TestMetaHashiCorpThreeVoterSupervisorRealProcess$' \
  -test.count=1 -test.v
```

Result: `PASS 9.49s`; log SHA-256
`8912af7c17e1382f1e501c1cf5b4f483e72361f13f365b3a3b4f8a10cfa01e3e`.

- Three `hashicorp-raft` Meta voters were each owned by a real
  `server supervise-hashicorp` process, with three RF3 Data processes.
- Initial leader `meta-3` was term 2, activation 1, applied 6.
- The fixture SIGKILLed leader child `3667007`.
- Survivor `meta-1` became leader in term 3.
- The same supervisor restarted `meta-3` as child `3667834`; it rejoined as
  follower, term 3, applied 12.
- The pre-kill payload was read back and a new file committed.
- SIGTERM of all supervisors stopped their owned children and released the
  HTTP and HashiCorp listeners.

The retained run root is:

```text
/srv/compactfs-xfs/disk4/mw-p1-regression-3679f31d-ZaDJ9i/hashicorp-work/compactfs-hashicorp-voter-supervisor-1472505875
```

## 2. Six-member started-rollback through reverse weighted serving

Command shape:

```text
COMPACTFS_META_MIGRATED_SIX_MEMBER_STARTED_ROLLBACK=1
COMPACTFS_META_FIRST_START_SERVING_ROOT=<evidence>/started-rollback-base
CPFS_META_ROLLOUT_PRODUCT_BINARY=<evidence>/compactfs
COMPACTFS_META_STARTED_ROLLBACK_REVERSE=1
TMPDIR=<evidence>/started-rollback-tmp
<evidence>/server.test \
  -test.run '^TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses$' \
  -test.count=1 -test.v
```

Result: `PASS 19.28s`; log SHA-256
`111e3c71c57649efeddcb9eb16535bc0303aae438ab6f253b50b17618a125bb1`.
The canonical evidence record is:

```text
/srv/compactfs-xfs/disk4/mw-p1-regression-3679f31d-ZaDJ9i/started-rollback-base/meta-first-start-serving-4249702179/migrated-addvoter-started-rollback-evidence.json
sha256 3251e3c3c7d4bcf0a5efa4f521db035e5ce578791c3ff5b99720ea3a375f08de
```

Observed lifecycle:

- The immutable migrated target stayed at three members with digest
  `3551521b...`. The revision-1 membership plan for effective members
  `meta-1..meta-6` had digest `ebe8ccc1...`.
- Three authenticated AddVoter operations and a six-process cold restart
  passed. The derived started-rollback plan SHA-256 was `fb88c641...`.
- Fence plus Begin committed at cut 47, term 4. The coordinator was SIGKILLed
  with only `meta-1` stopped and five targets still serving, then resumed from
  the stopped marker. A second SIGKILL was injected after all six targets
  stopped but before target proof.
- Owner-proof retry after `target_stopped` was an offline no-op. Six target-stop
  RPCs produced target-proof inventory `91350879...`.
- Six whole-root control copies were verified byte-for-byte. Six control-only
  processes elected `meta-2` at term 5. Quarantine moved all six stopped roots,
  and exact End reached checkpoint `closed`.
- Post-closed serving restarted from the control roots at `meta-4`, term 6,
  cut 51. Two pre-cut files were read, a new file was written, and the ended
  operation token was absent.
- The weighted source remained byte-identical and fenced at cut 6.
- The stopped HashiCorp control members agreed at cut 57, epoch 9, with native
  domains `namespace=56`, `placement=55`, `writer-lease=57`.
- Reverse replay produced weighted serving. After a real SIGKILL of the leader,
  new leader `meta-1` served at term 3, cut 71, epoch 10 and read the three
  expected files.

## 3. Production preflight negative controls

The current `cmd/cluster` tests were also run directly:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster \
  -run 'TestApplyConsensusOverrideProductionPreflight|TestHashiCorpTargetRuntimeProductionPreflightRejectsLoopback' \
  -count=1 -v
PASS 0.038s
```

The passing set covers loopback/unspecified/malformed/ambiguous service and
Raft addresses, a plan-added loopback voter, a wrong certificate pin, a wrong
server name, an expired certificate and target-runtime loopback refusal. Log
SHA-256:
`a24a3be6a06b875aa1c93ba88b9c3ce8a5bf61d78819bacaf6a8c685e534b713`.

This is local configuration validation, not DNS resolution, peer reachability,
separate-host proof or a running cutover.

## Repository verification

The current working tree containing the exact test/composition changes was
checked with:

```text
TMPDIR=/srv/compactfs-xfs/disk4/v3679/tmp
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

All three commands exited zero. The full-test log SHA-256 is
`ba177abf5211e6643fcf438d7aabcd69088698bc0546b5bc17de306291969bcf`.
An earlier invocation used an over-long temporary path and failed only when
Unix-domain sockets exceeded their platform path limit; a short disk4
`TMPDIR` rerun of the affected packages passed, followed by the complete suite
above.

## Remaining production gates

- Production default remains `weighted-raft`; HashiCorp is explicit opt-in.
- The complete switch still requires a separately provisioned multi-host
  rollout, external service/operator policy, physical power-loss testing,
  24-hour retention and an operator decision to change the default.
- Kubernetes/operator integration, HSM/KMS ownership, remote immutable audit,
  certificate-expiry monitoring and formal performance remain OPEN.
