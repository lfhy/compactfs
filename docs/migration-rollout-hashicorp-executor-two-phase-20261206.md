# Typed started-rollback stop ordering

The typed `HashiCorpTargetStopInventorySet` assembly in
`NewHashiCorpStartedRollbackExecutor` now invokes
`RunAllStoppedThenInventory`. Every manifest member must first complete the
authenticated stop boundary and expose its target-owned stopped marker. Only
after that first pass does the factory allow post-stop inventory and completion
publication.

The legacy `TargetStopAndInventory` callback remains caller-owned and keeps its
existing contract. The typed path fails closed when a member has only an
accepted marker, even if a stale completion file already exists; this prevents
the previous completion-first `Run` path from bypassing the stopped boundary.
The factory still does not assemble Meta/Auth CLI lifecycle, owner drain,
quarantine, Authority End, cross-directory atomicity, cross-host networking,
power-loss recovery, or formal performance qualification.

Focused normal and race tests cover the typed factory and the underlying
stop-all-then-inventory retry path. Test data is confined to `/srv/compactfs-xfs`
and does not touch `/data1` or the separate authority-engine worktree.
