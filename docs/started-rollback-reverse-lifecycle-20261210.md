# Started-rollback -> reverse -> weighted serving single lifecycle (2026-12-10)

Scope: same-host Linux, real product ELF, three HashiCorp Meta targets and
three RF3 Data members. This closes the R4 composition gap: one continuous
real process lifecycle now goes from migration serving through
started-rollback, a stopped HashiCorp cut, offline reverse prepare and native
replay, Data gate epoch advance, weighted Meta/Data serving, byte readback and
a leader SIGKILL. It is not cross-host, physical power-loss, 24-hour or formal
performance qualification.

## Entry point

`TestMetaInitializationTransitionProductRolloutProcesses` now continues the
existing full started-rollback lane when both flags are set:

```bash
root=$(mktemp -d /srv/compactfs-xfs/disk4/meta-sr-reverse-XXXXXX)
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
COMPACTFS_META_STARTED_ROLLBACK_FULL=1 \
COMPACTFS_META_STARTED_ROLLBACK_REVERSE=1 \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=$root \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaInitializationTransitionProductRolloutProcesses$' -count=1 -v -timeout=25m
```

The reverse step is a separate opt-in so the existing started-rollback gate
can still be run without it. Enabling both flags is what makes the chain a
single lifecycle; independent R3a/R3b fixtures are not substituted.

## What runs in one chain

1. The existing real migration, HashiCorp serving, started-rollback fence and
   operation Begin, operator snapshot, target-stop RPCs, two coordinator
   SIGKILL windows, control copies, control-only election, quarantine and End
   to `closed`.
2. Post-closed full Meta restart from the control roots, exact ended-fence
   clear, Data start, pre-cut reads and the `post-closed-rollback.bin` write.
3. The new step stops Data and all three post-closed Meta members, then reads
   each member's own stopped `authority.db` and requires all three stable cuts
   to agree on cluster, epoch, `last=committed=applied`, head hash, journal
   SHA-256 and domain maxima.
4. For every member the product `server migration-authority-reverse prepare`
   builds a separate weighted genesis from that member's own export, with
   `id:1:100` members, incarnation `started-rollback-reverse` and epoch
   `source_epoch+1`.
5. `replay-native` opens each prepared genesis into an absent serving
   Authority, absent namespace DB and absent placement index, registers
   namespace/placement/writerlease in Meta order, replays the journal and
   checks that expected and native watermarks are identical.
6. Data roots are copied while stopped, the original roots are hashed, and the
   copied Data gates are advanced through the product `/v1/authority/gate`
   endpoint from epoch 9 to 10 / incarnation `started-rollback-reverse`.
7. Real weighted Meta and Data processes start on fresh loopback endpoints.
   The client reads `authorized-first-start.bin`, `source-native-marker` and
   `post-closed-rollback.bin` byte-for-byte and writes/reads a new 16 KiB
   `reverse-weighted-serving.bin`.
8. The weighted leader is SIGKILLed, restarted, and the same three files plus
   the new write are read again through the replacement leader.
9. The stopped HashiCorp control roots and original Data roots are re-hashed
   and must be byte-identical, proving the reverse operator only read its
   source and the serving copy did not mutate the retained originals.

## Results

Product ELF SHA-256 `dfa25559564f501bbc79e006f4f5a8e4edb4ffa461df62d9bd227c2e2abe15c5`.

Two runs in `/srv/compactfs-xfs/disk4/meta-sr-reverse2-BdCmQ4`:

| run | source cut | head | reverse epoch | files read | killed leader | new leader | term | applied |
|---|---|---|---|---|---|---|---|---|
| 2763439607 | 45 | `8bc5d447...` | 10 | 3 | meta-1 | meta-2 | 3 | 59 |
| 930840464 | 45 | `75fe3ddf...` | 10 | 3 | meta-1 | meta-2 | 3 | 59 |

Each run had `namespace 44 / placement 43 / writer-lease 45` in the stopped
cut, replayed to exactly the same native watermarks. `reverse-weighted-serving.bin`
was then committed at cut 59. `-count=2` PASS `30.504s` (the retained run
reported 15.18s). A first attempt with the same implementation failed at Data
`/healthz` because the copied Data members were waited on before the new
weighted Meta existed; the test was corrected to start Meta before the Data
health wait and gate advance, then passed without changing product code.

The three prepared manifests have different digests because each binds a
different destination NodeID, but their `cut` objects are identical across the
three members. The test asserts the cut equality directly.

## Boundaries

- Only tests changed. No production code, wire, volume format, Sync, RF3,
  Lease/Fencing or CAS behavior changed.
- Same-host loopback processes and SIGKILL only. This is not cross-host,
  physical power loss, 24-hour retention, K8s/operator or formal performance.
- The production default remains `weighted-raft`; HashiCorp remains explicit
  opt-in. A default cutover, HSM/KMS, remote audit and cross-host migration
  remain OPEN.
- The original weighted source stays fenced and byte-identical; it is not
  served again and is not merged into this reverse target.
