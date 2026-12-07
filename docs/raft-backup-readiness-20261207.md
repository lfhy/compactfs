
The fixture now gives its 30ms Data heartbeat a 5s lease margin. The prior 500ms lease could expire under race/full-suite scheduling after the readiness probe and before the first mutation; the test does not cover lease-expiry failover.
# Backup restore readiness barrier (2026-12-07)

The paired three Meta/three Data backup restore test previously chose its first
Meta endpoint after a local `/healthz` response. A new leader can answer that
request while Data lease renewals and the leader's process-local registry are
still converging, so the first `CreateData` could correctly fail with
`required replicas unavailable`. Replaying that unknown mutation would hide a
real confirmation boundary and was not acceptable.

The test now waits, before any mutation, for all three Data processes to return
HTTP 200 from `/healthz`. It then reads each Meta `/replicaz` status and accepts
only a self-consistent `Leader`, `Ready`, `Active`, `VotingReady`, nonzero
`Term`, and `LeaderID == NodeID`. The same candidate term must remain stable for
50ms before a final Meta `/healthz` check. Only then does the test perform its
single first create/write; later read recovery retains its existing bounded
retry because those reads are idempotent.

Normal three-round and race runs pass. This is a same-host process-test
readiness correction. It does not establish cross-host, physical power-loss,
durability, or formal performance qualification.
