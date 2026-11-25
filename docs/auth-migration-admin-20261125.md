# Authenticated Auth migration fence control

2026-11-25 Auth's `/v1/auth/control` now recognizes
`authority.migration.fence`, `authority.migration.clear`, and `authority.migration.status` as an authenticated
admin-only control surface. The handler re-authenticates the presented credential from the current Auth snapshot;
physical replica keys and Meta/client roles cannot invoke it. The command-layer weighted and paired Auth assemblies
forward these methods to `authority.AdminMigrationHandler` while retaining `authority.raft` for physical replication.

Before the fence callback, `cmd/auth` holds `fs/cluster/auth.Server.Quiesce` across the local catalog mutation
admission and returns a versioned Auth generation/sequence proof. The Authority gate then serializes the fence with
Auth's WAL domain, performs a current-term quorum barrier, and rechecks the registered Auth applied watermark before
persisting the target-side fence. Auth management mutations that race the fence either finish before the local
barrier or are rejected after the Authority fence; no new management commit is acknowledged while the fence is active.
Clear still requires the exact migration ID and a fresh barrier, and status/clear remain reachable after fencing.

Auth has no Files namespace service; its quiesce evidence covers only this process's catalog mutation barrier and
generation/sequence observation. This is still not a complete target-before-write proof: it does not prove Meta's
native namespaces, other Auth/Meta members, external old-writer fencing, cross-host network isolation, or power-loss
durability.
