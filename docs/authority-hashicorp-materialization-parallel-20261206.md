# HashiCorp state materialization bounded staging

2026-12-06 adds a bounded I/O pipeline to
`MaterializeHashiCorpTargetState`. Destination and staging paths are still
preflighted in manifest order, and existing destinations are fully inspected
before any new copy starts. Missing member trees are copied and inspected by
at most four workers; results are stored by manifest index so the first error,
cleanup, and publication order remain deterministic. Every published member
still uses its existing rename and parent-directory `SyncDir` boundary, and
the source and destination inventories are re-read after staging and after
publication.

The change only overlaps independent local member copies. It does not create
Raft or WAL state, change volume formats, alter confirmation or durability
boundaries, or provide cross-directory atomicity. No throughput qualification
is claimed; cross-host and power-loss evidence remain open.

Validation for this commit:

- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority`
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority`

Both commands passed on the isolated test roots used by the package.
