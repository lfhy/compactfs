# HashiCorp release-pending readback gate (2026-12-06)

The scoped HashiCorp initialization transition now revalidates the bound
materialization checkpoint and inspects every opened target member immediately
before `ResumeServing` on a `release_pending` retry. The fresh inventory digest
must equal the transition intent's completed inventory digest. A changed
`raft.db`, snapshot tree or marker therefore leaves the rollout pending and
does not invoke the serving grant callback.

The existing target phase already performs this readback; this closes the
resume window after the proof/plan was durable. The check is local opened-state
evidence only. It does not add cross-directory atomicity, WAL conversion,
cross-host or physical power-loss qualification.
