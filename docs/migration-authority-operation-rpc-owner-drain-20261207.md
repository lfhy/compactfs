# Remote owner-drain callback adapter

`MigrationAuthorityOperationRPC.OwnerDrainCallback` now supplies the strict
`StartedRollbackExecutor.OwnerDrain` function for a coordinator that talks to
Meta or Auth over authenticated RPC. It checks the exact durable migration ID,
operation token and fence digest before invoking the attempt callback, rejects
nil contexts, nil callbacks, invalid operations and an empty Authority
endpoint, and propagates the callback error unchanged.

The adapter deliberately does not create a local lock or a synthetic lease.
The attempt's `Begin` callback enters the Meta generation registry or Auth
life-scoped owner session, and its `End` callback leaves that remote session;
the local mutation barrier therefore remains held across target proof,
quarantine and End. A failed End remains visible to the executor for retry.

The focused normal test drives a real authenticated HTTP RPC server and
asserts the `begin -> target -> end` ordering while the remote operation is
active. Input negatives cover nil context, nil callback, mismatched and invalid
operation tuples, and missing endpoint. Normal and race tests are package
evidence only; production CLI assembly, target lifecycle/readback,
cross-directory atomicity, cross-host networking, power loss and formal
performance remain open.
