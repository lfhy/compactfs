# HashiCorp Authority root-set SIGKILL resume (2026-12-10)

## Result

`PrepareHashiCorpAuthorityRootSet` now treats a partially published per-member
root set as resumable operation evidence instead of rejecting every partial
set. A retry re-locks and rereads the stopped weighted source, validates each
already published member and each deterministic staging directory against the
same migration and target identity, then stages and publishes only the missing
members.

The real product CLI path was exercised with 128 target members. The process
was SIGKILLed after 5 destination roots had become visible. The exact same
`server migration-authority-root-set prepare` command then completed all 128
members in 1.46 s. The already published member's migration bytes stayed
unchanged, the stopped source `authority.db` SHA-256 stayed unchanged, all roots
validated against the source manifest and target digest, and no staging residue
or `authority.db`/authority engine marker remained in a fresh root.

## Safety rules

- A complete destination root is accepted only after the existing strict
  migration/target validation. The source is still locked and reread first.
- A destination with its deterministic staging sibling is ambiguous and fails
  closed, even if either individual copy looks valid.
- A staging root is adopted only when its canonical migration and target
  manifests match the current source cut and target digest.
- A malformed staging root fails closed and is retained as evidence. This call
  does not delete or quarantine evidence produced by an earlier process.
- Artifacts created by the current call are still quarantined if a later step
  in that call fails. Destination and staging roots adopted from an earlier
  interrupted call are retained for another exact retry.
- Cross-directory publication remains non-atomic. Each root is published by
  Linux `renameat2(RENAME_NOREPLACE)` and its parent is fsynced separately; a
  crash can still expose a prefix, but a retry can now validate and finish it.

## Verification

Focused package tests:

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run 'TestPrepareHashiCorpAuthorityRootSet|TestRollbackHashiCorpAuthorityRootSet' \
  -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -count=1
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run 'TestMigrationAuthorityRootSet' -count=1
```

PASS: focused `0.076 s`; complete Authority package `152.084 s`; focused
server root-set tests `0.024 s`.

Real product process command:

```bash
COMPACTFS_META_ROOT_SET_SIGKILL=1 \
COMPACTFS_META_ROOT_SET_RETAIN=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_ROOT_SET_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-root-set-sigkill-RyKXCpOy \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMigrationAuthorityRootSetProductCLIResumesAfterSIGKILL$' \
  -count=1 -v -timeout=5m
```

PASS `1.475 s`; retained run root
`/srv/compactfs-xfs/disk4/cpfs-root-set-sigkill-RyKXCpOy/compactfs-root-set-sigkill-2630812517`.
Product ELF SHA-256:
`28c3132c5671c624ce555147a5a17df2b9808eb3b12e61ceaea2541326034c91`.

## Boundary

This closes crash-resume of the offline fresh-root publication prefix on one
host. It does not convert weighted WAL/native state, start Raft, authorize
serving, make cross-member publication atomic, survive physical power loss, or
qualify a production engine cutover. Cross-host, power loss, K8s/operator, HSM /
remote audit, 24 h retention and formal performance remain OPEN.
