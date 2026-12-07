# Remote owner-drain callback adapter

`MigrationAuthorityOperationRPC.OwnerDrainCallback` now supplies the strict
`StartedRollbackExecutor.OwnerDrain` function for a coordinator that talks to
Meta or Auth over authenticated RPC. It checks the exact durable migration ID,
operation token and fence digest, reads authenticated status, and when the
operation is still active replays the same Begin token before invoking the
attempt callback. This lets a restarted coordinator rebuild the service-local
owner barrier. It rejects nil contexts, nil callbacks, invalid operations,
malformed token-without-operation status and an empty Authority endpoint.

The adapter deliberately does not create a local lock or a synthetic lease.
For an absent operation, the attempt's `Begin` callback enters the Meta
generation registry or Auth life-scoped owner session; for an active durable
operation, the status-triggered replay does that re-entry first. The attempt's
`End` callback leaves that remote session; the local mutation barrier therefore
remains held across target proof, quarantine and End. A failed End remains
visible to the executor for retry.

The focused normal test drives a real authenticated HTTP RPC server and
asserts the `begin -> target -> end` ordering, active-operation re-entry and
initial/ended status paths while the remote operation is active. Input
negatives cover nil context, nil callback, mismatched and invalid operation
tuples, active-operation mismatch and missing endpoint. Normal and race tests are package
evidence only; production CLI assembly, target lifecycle/readback,
cross-directory atomicity, cross-host networking, power loss and formal
performance remain open.
