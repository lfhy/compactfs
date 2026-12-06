# Started rollback target manifest binding

`StartedRollbackExecutor` now binds every HashiCorp target proof to the durable rollout target identity before writing `target_stopped` or `quarantine_partial`. It reloads the canonical target manifest, compares migration ID and target digest with the durable state, recomputes the manifest's sorted member-set digest, and rejects a proof that omits or adds a target member.

This closes the executor gap left by the proof codec: the proof's own member-set digest proves only internal consistency, while the manifest comparison proves that the authenticated target group is the set being quarantined. Per-member identity, post-stop inventory freshness, owner drain and quarantine directory effects remain caller-owned callbacks and are still not inferred from exit status or marker presence.

The existing three-member weighted-source rollback regression now supplies target-a/b/c completion evidence and verifies a two-member proof is rejected before lifecycle callbacks. Focused normal testing passed; the check remains same-host and does not establish cross-directory atomicity, cross-host or power-loss recovery.
