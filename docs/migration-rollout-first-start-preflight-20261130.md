# MigrationRollout fresh HashiCorp first-start preflight

`MigrationRolloutConfig` now accepts the optional
`HashiCorpFirstStartRestoreBundlePath` and
`HashiCorpFirstStartSeedInventoryPath` pair for a fresh HashiCorp target. The
paths are bound into rollout state v4 by canonical SHA-256 digests and are
rejected when they alias the target manifest, completed inventory, or receipt.

Before the first durable rollout state and before every stop/fence/start
resume, the coordinator loads the target manifest, conversion receipt, seed
inventory, and the disk-bound all-member first-start bundle. A missing or
tampered sidecar therefore fails before an external lifecycle command. The
completed target inventory validator is deliberately not fed the initializing
seed inventory.

During `starting`, a fresh rollout publishes only the target manifest into
each explicitly mapped Authority runtime root. It does not publish the
conversion receipt or a completed inventory before `Node.Start`; doing so
would authorize an initializing member and create a restore deadlock.

After target proof, the coordinator requires every member to expose a
completed bootstrap marker, inspects the complete target state, publishes a
separate completed inventory, and then promotes receipt/inventory evidence per
runtime root with the existing no-replace helper. A missing or initializing
member leaves the rollout before `serving`; partial per-directory promotion is
retryable and is not described as cross-directory atomic.

The target runtime now honors two canonical no-replace files in its Authority
root: a hold is required before `Node.Start` for a sidecar-marked initializing
member, and a matching release is required before the activation callback can
run. The release also rechecks the promoted receipt and completed inventory on
each activation attempt. This is a local durable gate; operator-owned
quiesce/fence, weighted WAL conversion, cross-host, and power-loss evidence
remain separate requirements.

Validation: `CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster` plus the repository
wide pure-Go tests, vet, and build required by the root development policy.
