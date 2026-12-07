# Product-owned started-rollback preparation

`server migration-rollout started-rollback-prepare` is now the explicit
product-owned preparation action before `started-rollback`. It validates the
durable rollout phase and HashiCorp identities, reads the authenticated live
Authority fence, loads the manifest-bound rollback inventory, computes the
portable inventory digest, publishes or reloads the canonical operation token,
and calls authenticated Begin before binding `HoldStarted` into durable
rollback state.

The operation artifact is no-replace and Begin retries reuse its token after a
lost response. The action does not stop targets, publish owner proof, move
quarantine roots or call End. Those lifecycle stages remain explicit executor
work and are still not fully qualified in a real product process rehearsal.
