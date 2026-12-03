# MigrationRollout ID and real fence compatibility

The coordinator previously initialized each rollout with `cluster.NewSecret`,
which encodes 32 random bytes as a 43-character base64url secret. Both
`Authority.InstallMigrationFence` and
`BuildHashiCorpFirstStartActivationHold` require a 32-character lowercase hex
migration ID. A state created by the public first `Step` therefore could not
pass these existing production gates.

New rollout states now use 16 cryptographically random bytes encoded as
lowercase hex. The state JSON format and version remain unchanged. Readers do
not rewrite or reject historical nonempty rollout IDs, because external
idempotency, proofs and any existing holds bind their original bytes.

This fixes ID syntax only. Receipt-backed first-start still needs the
coordinator to bind and reuse the already installed source fence ID, and
post-Start finalization must distinguish an opened Authority root from an
offline manifest-only root. Both remain separate open integration issues.

The regression obtains its ID from public `MigrationRollout.Step`. It passes
that exact ID to a real single-voter weighted `InstallMigrationFence`, checks
admission is fenced, closes the runtime and rereads the durable fence. A
separate case builds a first-start hold with the public ID. Both tests fail on
the previous production code, with the existing identity-validation errors,
and pass after the generation fix. Four versioned legacy-state cases retain
the original 43-character ID through public Status and resumed Step.

Original failure and fixed logs are retained under
`/srv/compactfs-xfs/disk2/cpfs-rollout-id-20261203-8d5cdaw6/` as
`old-fail.log` (exit 1) and `fixed-regression.log` (exit 0). The independent
weighted runtime establishes ID API compatibility only, not a complete
source-to-target migration or a performance result.

Validation passed with disk2 temporary files: complete `cmd/cluster` normal
4.433s and race 124.322s, full repository pure-Go tests, `go vet ./...`,
trimpath product build and `git diff --check`.
