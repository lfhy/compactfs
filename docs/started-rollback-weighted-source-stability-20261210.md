# Started rollback: retain the fenced weighted source without implicit resume

Date: 2026-12-10

## Scope

This record extends the real four-member migrated HashiCorp started-rollback
process gate. It proves that the original weighted source Authority remains
byte-identical and durably fenced through the entire target serving, target
stop, control-copy, quarantine, operation End and post-closed serving
lifecycle. It does not start the original weighted source after the target has
accepted post-cut writes.

The distinction matters: no reverse-migration or merge protocol exists. A
serving restart of the old weighted source could accept clients while silently
omitting data written to the HashiCorp target after the cut. Resume therefore
remains an explicit future operator workflow, not an implicit rollback step.

## Product lane

Command family:

```text
TestMetaMigratedHashiCorpStartedRollbackProcesses
```

The test used the real product ELF built from clean `ad9eac89`:

```text
/srv/compactfs-xfs/disk4/cpfs-writepath-pinned-20261210/base-compactfs
SHA-256 63bca73e3186db899eee6607e1661d524b2d60026c2fe99b7b3e523d799e36a8
```

The retained pass root was:

```text
/srv/compactfs-xfs/disk4/startedrb-source-20261210g.n0bCx0/meta-first-start-serving-3010315024
```

That run completed the four-member AddVoter and cold restart, started-rollback
prepare/fence/Begin, operator snapshot, two coordinator SIGKILL windows,
target stop and proof, four whole-root control copies, control-only election,
control-bound quarantine, exact End to `closed`, full target restart, fence
clear and serving. Before-cut data was read back and a new file was written and
read after serving resumed.

The retained evidence records:

- effective target members `meta-1` through `meta-4`;
- original weighted source Authority digest
  `33966a886bb7c518d6c92ff83c6d038259964b4c07f5ec7872444fa1e5a242d1`;
- target post-stop inventory digest
  `93e517afe34dc2afa33761cd78cfd7586efc4a91706e820e02a929b0167cd926`;
- checkpoint `closed`; control-only leader `meta-4` term 5;
- post-closed serving leader `meta-1` term 6, applied cut 51;
- ended operation token absent after exact fence clear.

The test now holds the source Authority directory byte-stable across the
whole lifecycle and separately compares the decoded source `Fence.Source`
applied cut with the baseline captured immediately after loading the rollback
operation. Clearing the operation token on the HashiCorp target is expected;
it is not compared with the weighted source cut.

## Verification

Retained verbose run:

```text
PASS 11.57s
```

Three additional fresh roots, each run once:

```text
11.993s
11.724s
11.073s
```

All four successful runs logged the source as byte-identical and fenced, and
all completed the post-`closed` readback/new-write stage.

One earlier attempt in a separate fresh root stopped before the rollback
lifecycle had changed the source or target: the operator `snapshot create`
received `RPC transport: failed to get reader: failed to read frame header:
EOF`. The same gate then passed four consecutive fresh-root runs. The failed
attempt published no snapshot file and no rollback artifact. This transient is
recorded rather than converted into a success claim. The gate does not retry a
snapshot transport failure, because a blind retry could hide a real
control-plane output ambiguity.

## Boundary

This is same-host loopback product-process evidence. It is not cross-host,
physical power-loss, 24-hour retention or formal performance qualification.
The original weighted source is intentionally left stopped and fenced; reverse
migration/merge and an operator resume protocol remain OPEN.
