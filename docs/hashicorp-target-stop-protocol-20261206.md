# HashiCorp target stop acceptance protocol (2026-12-06)

The target-side protocol in `fs/cluster/authority/hashicorp_target_stop_protocol.go`
and `cmd/cluster/hashicorp_target_stop_rpc.go` adds an authenticated,
read-only lifecycle boundary for the durable stop-intent marker.

The request carries the canonical absolute marker path, its SHA-256, the
target member ID and the caller ID. The handler requires the admin role,
matches the caller to the authenticated principal, binds the path/member to
the local handler, reloads the marker through the strict descriptor/symlink
checks and recomputes its canonical digest. The response is a versioned
`accepted` acknowledgement containing only that binding and an acceptance
time. Exact response validation is performed by the RPC client adapter.

This protocol is intentionally not wired into Meta/Auth `Run`: a handler that
cancels and waits for its own process would deadlock or close its response
before the caller can observe it. `accepted` means the target validated the
durable intent; the parent supervisor still owns cancellation, `Run`/process
wait and post-stop inventory/readback. No stopped, drained, exit or serving
claim is made by this step.

Validation uses isolated marker fixtures under `/srv/compactfs-xfs/disk4` and
normal/race tests for the Authority handler and client adapter.
