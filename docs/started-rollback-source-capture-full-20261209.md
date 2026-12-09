# Started rollback from a real HashiCorp source capture

2026-12-09. Scope: same-host Linux, real product ELF, three Meta members and
three RF3 Data members. This record closes the composition gap between the
existing source-capture/migration fixture and the existing started-rollback
full lifecycle. It is not cross-host, physical power-loss, Kubernetes/operator,
24-hour retention or formal performance evidence.

## What now runs

`TestMetaMigrationSourceCaptureProcesses` can opt into the full lifecycle with:

```bash
COMPACTFS_META_SOURCE_CAPTURE_STARTED_ROLLBACK=1 \
COMPACTFS_META_STARTED_ROLLBACK_FULL=1 \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/path/to/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaMigrationSourceCaptureProcesses$' -count=1 -v -timeout=20m
```

The fixture still performs the real weighted source capture, conversion,
fresh-seed and three-target startup. It then runs one continuous product chain:

1. `started-rollback-prepare`, exact fence and operation Begin (cut 48).
2. Operator snapshot (`generation 2`, applied/index bound).
3. Real `authority.hashicorp.target.stop` RPCs with two coordinator SIGKILL
   windows: first after exactly one target-owned stopped marker exists, then
   after all three markers exist but before target proof.
4. Offline owner-proof recovery/retry; the second owner-proof invocation is a
   no-op with an unchanged proof digest.
5. Three whole-root control copies, three control-only Meta processes
   (`term 4`), proof-bound quarantine and exact End to `closed`.
6. Full Meta restart from the verified control roots (`term 5`, cut 52), exact
   fence clear, Data start, pre-cut readback and a new 16 KiB write. The ended
   operation token is absent.

Pre-cut reads are now explicit fixture data rather than two hard-coded files:
the source-capture lane verifies `after-cut-target.bin` and
`before-kill-target.bin`, while the first-start/migrated fixtures keep their
original baselines. The post-closed phase starts Data after the exact fence
clear but before the serving-health wait, because Meta activation opens Files
only after Data registration; lookups and reads retry the complete
lookup/open/read path for a bounded 30 seconds.

## Product fix

`runMetaAuthorityControl` previously ignored `--audit-log` in control-only
mode. It now installs the same append-only, fsync-before/after JSONL audit
handler used by a regular Meta. The recovered lifecycle records successful
`authority.hashicorp.target.stop` (`end/ok`, three targets) and
`authority.migration.operation.end` (`end/ok`) events from the same product
processes that executed the control operation. This remains a local audit file:
it is not remote, tamper-evident or dual-control evidence.

## Verification

- `TestMetaAuthorityControlOnlyServesExactFencedEnd` PASS 3.30 s, including the
  new control-only audit assertion.
- Source-capture full lifecycle:
  - `-count=1` PASS 9.08 s, runtime JSON `success=true`,
    `started_rollback_prepare=true`, `started_rollback_full=true`,
    `started_rollback_audit_events=50`.
  - `-count=2` PASS 10.72 s and 10.92 s (21.66 s total), audit events 48 and 50.
- Product ELF SHA-256:
  `d977b29ce2f6449ae9101174c9be90bb87c6fc050fd32e6caacf6fc9dc4289f7`.
- Evidence roots:
  `/srv/compactfs-xfs/disk4/sourcecap-startedrb-20261209i/meta-source-capture-3076148477`
  and
  `/srv/compactfs-xfs/disk4/sourcecap-startedrb-20261209j/meta-source-capture-2699340434`,
  `.../meta-source-capture-3300782133`.
- Audit JSONL is retained under the same roots as `<member>.audit.jsonl`.

## Boundaries kept OPEN

- Same-host loopback processes; no cross-physical-host transport or clock
  independence.
- SIGKILL of test-owned processes is not power loss, torn write or disk-cache
  loss.
- The test owns the stop/restart choreography; it is not a Kubernetes operator
  or a production systemd unit in this lane.
- Three target Meta members only; `>3` member started-rollback composition is
  separate.
- 24-hour retention and formal performance are not measured.
- The audit sink is a local append-only file, not remote shipping, hash-chained
  storage, HSM/KMS policy or dual control.

