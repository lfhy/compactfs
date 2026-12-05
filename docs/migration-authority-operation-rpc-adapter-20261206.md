# Authenticated Authority operation RPC adapter (2026-12-06)

`cmd/cluster/migration_authority_operation_rpc.go` adds a short-lived,
authenticated client for `authority.migration.operation.begin`, `status`, and
`end`. Every call dials and closes its own WebSocket RPC connection. Begin and
End responses are checked against the exact caller-owned operation token and
immutable fence SHA-256 before they are returned to
`StartedRollbackExecutor`.

The adapter is only the Authority RPC boundary. It does not hold Meta/Auth
filesystem mutation barriers, stop target members, collect stopped/readback
proof, quarantine directories, or release a distributed owner-drain session.
Those callbacks remain required and caller-owned until the production
lifecycle session is implemented.
