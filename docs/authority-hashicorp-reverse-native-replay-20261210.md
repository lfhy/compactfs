# HashiCorp → weighted reverse native replay

Date: 2026-12-10

## Scope

This record closes the first half of R3 from
[multiwriter-five-track-review-07a51ceb-20261210.md](multiwriter-five-track-review-07a51ceb-20261210.md):
the reverse genesis produced by
[authority-hashicorp-reverse-cli-20261210.md](authority-hashicorp-reverse-cli-20261210.md)
can be opened with fresh empty native stores and replayed to the exact
HashiCorp target cut. It does not read Data objects, start serving, or prove a
composition.

The command is:

```text
compactfs server migration-authority-reverse replay-native \
  --destination <validated reverse genesis> \
  --authority <fresh serving Authority copy> \
  --metadata <fresh native metadata database>
```

## Contract

- The validated reverse genesis is copied, never opened in place. The source
  artifact therefore stays re-validatable evidence, and a second replay cannot
  mutate it.
- The copy accepts only regular files and directories; symlinks and special
  files fail closed. Files and directories are fsynced before the copy is
  opened.
- `--authority`, `--metadata` and the derived index (default
  `<metadata>.cluster-objects.db`) must all be absent. A blind retry after a
  crash fails closed instead of double-applying the journal; the operator must
  remove the partial native files before retrying.
- The serving Authority is opened inactive with the manifest's weighted
  identity. Raft never starts, no transport is registered and nothing is
  served.
- Namespace, placement and writerlease are registered in the same order as
  Meta serving, then replayed with `Authority.ReplayDomain`. The replay must
  end at the manifest's `DomainApplied` watermarks, and the authority cut must
  equal the manifest cut.
- Namespace and placement are closed and reopened without the Authority; the
  persisted cuts must still match. writerlease is WAL-only by design and has no
  native database of its own.
- The source is re-validated after replay to catch a concurrent swap. Native
  Data readback and serving remain outside this command.

## Evidence

Real retained started-rollback target, fresh reverse prepare with product ELF
SHA-256 `dde2dc52f092be23402cd13cfb70d991cb74019edff10f986f872d7718fd0db5`
(manifest `ad0c34b1fe361f596c1fdb990353e700f2535396eb1f4991eb2f0bfce1dc39d9`,
source head `020646147c05f02974d39e71b2f13b95`):

```text
source:
/srv/compactfs-xfs/disk4/reverse-replay-e2e-8K5b6DND/prepared

cut: last=committed=applied=47
expected: namespace=46 placement=45 writer-lease=47
native:   namespace=46 placement=45 writer-lease=47
persisted after reopen: namespace=46 placement=45
serving_started=false data_readback_checked=false
```

The replay finished in the product CLI and again in the opt-in
`TestMigrationAuthorityReverseReplayNativeRetainedArtifact`; both runs left the
prepared source re-validatable and produced the same watermarks. The copy was
written under the same disk4 isolation root, not `/data1`.

Synthetic tests cover strict CLI parsing, absent-native refusal, source
preservation after a replay failure, symlink refusal in the authority copy, and
the no-serving flags. The synthetic payload is not a valid native command, so
the failure test asserts fail-closed behavior rather than success.

## Remaining gates

1. Read back the target's post-cut files byte-for-byte from real Data volumes
   and start real multi-process Meta/Data serving on the replayed state.
2. Exercise two coordinator SIGKILLs around native replay/serving.
3. Run the single migration → HashiCorp serving → started-rollback → reverse →
   weighted lifecycle.
4. Cross-host, physical power loss, 24-hour retention and formal performance
   remain OPEN. Same-host CLI evidence is not a substitute.
