# Five-member started-rollback revalidation at 361cf611 (2026-12-10)

## Scope

This reruns the existing opt-in five-member migrated HashiCorp
started-rollback product lane against `361cf611` after the migration-hold
follower serving-drain change. It adds no production code and no new
qualification; it checks that the real target-stop, control-copy, quarantine,
End and post-`closed` serving lifecycle still completes on the current tree.

Same-host loopback only. This is not cross-host, physical power-loss, 24-hour,
unbounded-membership or formal performance evidence.

## Build and run

Product ELF: `bin/compactfs`, built from the current source with
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`

SHA-256:

```text
e0506591321c16628d7e39385ebe641b6841280e773176f5d138433043aab8da  bin/compactfs
```

```bash
COMPACTFS_META_MIGRATED_FIVE_MEMBER_STARTED_ROLLBACK=1 \
COMPACTFS_META_FIRST_START_SERVING_ROOT=/srv/compactfs-xfs/disk2/startedrb-final-361cf611.BrtbPTvw \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaMigratedHashiCorpFiveMemberStartedRollbackProcesses$' \
  -count=1 -v -timeout 20m
```

Result: `PASS: TestMetaMigratedHashiCorpFiveMemberStartedRollbackProcesses
(11.69s)`; the package line was `ok ... 11.717s`.

The run used the isolated disk2 root above. No `/data1` path was read or
written by the test.

## Observed lifecycle

- The real migrated three-member HashiCorp target accepted two authenticated
  AddVoter operations for `meta-4` and `meta-5`; both empty-root voters received
  a typed InstallSnapshot restart, and all five product processes cold-restarted
  with the committed five-member configuration.
- The immutable target and conversion receipt remained three-member. The v2
  effective started-rollback target covered `meta-1..meta-5` and stayed bound
  to the source target digest, plan revision/digest and every member certificate
  pin.
- `started-rollback` fence/begin committed at cut 47, term 4. The operator
  snapshot was generation 2, index 349, term 4, 98,751 bytes, SHA-256
  `09c15729...`.
- Two coordinator SIGKILLs were followed by recovery. All five target stop RPCs
  produced stop/proof completion data, followed by five whole-root control
  copies and a control-only leader at `meta-2`, term 5.
- Quarantine and the exact control-bound End reached checkpoint `closed`.
- A full Meta restart from the five control roots elected `meta-1` at term 6,
  cleared the exact fence, read the pre-cut files, wrote and read back
  `post-closed-rollback.bin`, and then observed the ended operation token
  absent at applied cut 51.
- The original weighted source Authority remained fenced at cut 6 with no
  operation token and unchanged bytes.

Key identifiers from the retained evidence:

```text
source target digest      94bfda199aa11fbba316188cc0e47d93e0a849bd1a86388708c4bfca9a32c4f1
effective target digest   90a0bd942c152d9f80e81d4953d9d2b19fff07441b926eaa43a9797f9a2a4b4c
plan digest               ad877c90766699bc0cb8f799317e8143bfb857b63b812ee7d972ae500e56a87d
started-rollback plan    29de2377d63e86720b30a2541d8ab3f65d14ec58cab4261a8cd3814498a79cc1
source authority digest   a67785af604d614e510fdc31bda4aaebf62ce4ead818f3974922959eb7c78ed2
target proof inventory    82a7a55141ecdc18e74b5aa438014f262ce16e977ddacd2731e5c67e808df9de
```

Evidence root:

```text
/srv/compactfs-xfs/disk2/startedrb-final-361cf611.BrtbPTvw/
  meta-first-start-serving-3632364546/started-rollback-full-lifecycle.json
```

## Run stability observation

An earlier immediate run on the rebuilt ELF retained a failure before rollback:

```text
/srv/compactfs-xfs/disk2/startedrb-final-361cf611.vlHdPo/meta-first-start-serving-580424793/started-rollback-snapshot.stderr.log
RPC transport: failed to get reader: failed to read frame header: EOF
```

That run had reached `owner_drained`, cut 47, term 4 when `server snapshot
create` failed. It is retained and is not counted as a pass. The fixture still
does not retry that immediate snapshot command. A subsequent explicit
`-count=3` passed in 10.54s, 10.75s and 11.04s at
`/srv/compactfs-xfs/disk2/startedrb-debug-361cf611.PPkfjB`; the recorded
`-count=1` run above then passed on the same rebuilt ELF. This observation is
not evidence that an ambiguous post-send failure is safe to retry.

## Boundary

This closes only the current-HEAD regression check for the exact five-member
same-host lifecycle. It does not qualify six or more real product members,
mixed-version rolling upgrade/downgrade, cross-host operation, physical
power-loss, torn writes, 24-hour retention or formal performance. Production
Meta/Auth defaults remain weighted; selecting the HashiCorp engine still
requires the explicit rollout contract.
