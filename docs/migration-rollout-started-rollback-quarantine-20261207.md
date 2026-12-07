# Started-rollback quarantine preparation (2026-12-07)

`server migration-rollout started-rollback-quarantine` consumes a retained
`target_stop` proof and an active Authority operation. It reloads the target
and Authority manifests plus the durable rollback inventory through
`NewHashiCorpStartedRollbackQuarantineSet`, re-enters the exact operation hold,
and submits only the pending target members to the existing whole-root
quarantine helper. The helper revalidates identities, inventory and explicit
destination/quarantine maps on every retry; partial renames remain retryable.

On success the command advances the sidecar to `quarantine_partial` with the
complete sorted member set. It does not call Authority `End`; an active hold
therefore remains available for a separate finalization/recovery step. Missing
or ended operations fail closed before any root move.

This is a staged same-host filesystem and Authority boundary. It does not
qualify final End/EndStatus recovery, cross-directory atomicity, cross-host
networking, physical power loss, or formal performance.
