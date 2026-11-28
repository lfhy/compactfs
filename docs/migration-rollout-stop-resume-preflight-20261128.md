# HashiCorp rollout stopping-resume source preflight (2026-11-28)

When `MigrationRollout` has durably entered `stopping`, a process crash can
occur after the idempotent Stop command returned but before the next phase was
written. Resuming that intent must repeat Stop, but it must not repeat it after
the prepared HashiCorp source tree has changed.

The `stopping` retry path now validates the complete source inventory and every
configured member directory with `ValidateHashiCorpTargetState` before running
the Stop command. The existing inventory digest check remains in
`validateBundleForState`; the directory-level check catches a changed
`raft.db`, bootstrap marker, snapshot, or member path when the inventory JSON
itself is unchanged. A mismatch leaves the durable phase at `stopping` and
does not invoke Stop. The already-existing preflight at initial intent and
`prepared`→`stopping`, plus the post-fence materializer recheck, remain
unchanged.

`TestMigrationRolloutRejectsChangedHashiCorpSourceOnStoppingResume` mutates a
source member after forcing a persisted `stopping` intent and asserts both
fail-closed behavior and no additional Stop helper invocation.

Validation:

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster
```

This is local rollout crash-window hardening. It does not provide operator
drain/fence semantics, weighted-to-HashiCorp WAL/native conversion,
cross-host networking, or power-loss qualification.
