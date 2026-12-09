# HashiCorp → weighted reverse genesis operator lifecycle

Date: 2026-12-10

## Scope

This record adds the product operator boundary for the offline reverse
primitive introduced in
[authority-hashicorp-reverse-genesis-20261210.md](authority-hashicorp-reverse-genesis-20261210.md).
It does not replay native databases, read Data objects, start Meta/Auth serving
or change the production default engine.

The command is:

```text
compactfs server migration-authority-reverse prepare|rollback
```

`prepare` consumes one stopped HashiCorp target `authority.db`, writes a fresh
weighted Authority journal plus a new weighted Raft hard state, and publishes a
v2 reverse manifest. `rollback` only moves that already validated, stopped
destination into a caller-supplied quarantine directory; it never deletes the
artifact.

## Operator contract

- `--members id:weight:priority,...` is required for `prepare`. The complete
  weighted member identity is stored in the manifest and checked against
  `weighted-raft.db`.
- `--node-id`, `--peer-node-id`, `--incarnation`, `--epoch` and
  `--raft-cluster-id` form a new identity. The epoch must be greater than the
  HashiCorp source epoch and the incarnation must differ.
- `--cluster-id` is optional; when present it must equal the source cut.
- The destination must be absent. Native DBs are intentionally absent from the
  result and must later be created empty so weighted replay rebuilds the cut.
- The source export is read through a bounded regular-file descriptor. On Linux
  the final path uses `O_NOFOLLOW`.
- Staging is deterministic for the source journal:
  `<destination>.authority-reverse-staging-<journal-prefix>`. A blind retry
  after a crash fails closed instead of creating another hidden conversion.
  An operator may archive the residue and rerun the same command.
- `rollback` validates the destination engine marker, journal/cut, domain
  watermarks and weighted Raft identity before a single same-filesystem rename.
  An existing quarantine path fails closed. Repeating rollback cannot move the
  quarantine twice.

## Evidence

### Retained real target

The retained started-rollback target was converted through the real product
binary `bin/compactfs` (SHA-256
`61a360af92f1bd564799d7fd24dd48bd4f8589db93eb86e60820d80f15773bc0`, manifest v2):

```text
source:
/srv/compactfs-xfs/disk4/startedrb-source-20261210g.n0bCx0/
meta-first-start-serving-3010315024/started-rollback-quarantine/meta-1/authority.db
source sha256:
1e9987f6133f0753ffc22e94a4c5504aa0d034b03412c0f19c5097424fb81d65

cluster: namespace-install-authority
cut: last=committed=applied=47
head: 020646147c05f02974d39e71b2f13b95
manifest: 6b846c77df6ff46a5173940ca0c6a9e25b564b75e3f7f3c715ec1585b60420a5
```

`prepare` and `rollback` both returned success. The destination contained the
converted journal and weighted Raft state, no native database, and was retained
under quarantine after rollback:

```text
/srv/compactfs-xfs/disk4/reverse-cli-v2-retained-jcP38Ovl/quarantine
```

This proves the operator path can consume the real retained HashiCorp cut. It
does not prove native replay, file readback or serving.

### Real process SIGKILL

Opt-in product test:

```text
COMPACTFS_MIGRATION_AUTHORITY_REVERSE_INTERRUPT=1
CPFS_META_RESTART_BINARY=<product binary>
go test ./cmd/server \
  -run TestMetaMigrationAuthorityReversePrepareInterruptProcess -count=1
```

PASS `17.20s` with product binary `61a360af...` and manifest
`bd91c3f34eeafa485e12549111b17112e7795ee5a5038ea75d7662a82b374914`. The test
inflates a synthetic stopped HashiCorp source to about 16 MiB, launches the
actual product `prepare`, observes the deterministic staging DB after
1,900,544 copied bytes, and sends `SIGKILL`.

After the kill:

- the destination did not exist;
- the source SHA-256 was unchanged;
- the deterministic staging directory remained with partial bytes;
- an immediate blind retry failed with `staging directory already exists`;
- archiving the staging directory allowed the same command to complete;
- `ValidatePreparedHashiCorpReverseGenesis` passed;
- product `rollback` moved the destination exactly once;
- `ValidateQuarantinedHashiCorpReverseGenesis` passed;
- a repeated rollback failed closed and left the quarantine in place;
- the source SHA-256 remained unchanged.

This is a same-host real-process failure injection. It does not cover physical
power loss, filesystem/storage loss, a second crash after quarantine, native
replay or cross-host behavior.

## Automated coverage

- `fs/cluster/authority`: stable-cut inspection, journal/hash/domain binding,
  deterministic staging collision, source-file read, prepared manifest/database/
  Raft validation, tamper rejection, quarantine and repeated-operation failure.
- `cmd/server`: strict CLI parsing, member-format rejection, prepare JSON,
  normalized members, no native copy, rollback JSON and repeated rollback.
- The real retained target and real-process SIGKILL are opt-in because they use
  external artifacts or the built product ELF.

## Remaining gates

1. Open the converted directory with real empty namespace/placement/writerlease
   native DBs and replay to the target cut.
2. Read back target post-cut files byte-for-byte and start real multi-process
   Meta/Data serving.
3. Exercise two coordinator SIGKILL windows around native replay/serving.
4. Compose migration → HashiCorp serving → started-rollback → reverse → weighted
   in one real product lifecycle.
5. Cross-host, physical power loss, 24-hour retention and formal performance
   remain OPEN.

