# HashiCorp seed idempotent image binding

`PrepareHashiCorpAuthoritySeed` now revalidates every already-present
initializing member with `hashicorpraft.ValidateFreshStaticSnapshot` during an
all-member idempotent retry. The check binds the exact target identity,
initializing bootstrap marker, fresh configuration log and snapshot envelope to
the current artifact payload SHA-256 before returning the existing seed
inventory. A retry that supplies another CPFSAIM1 image therefore fails closed
without rewriting member directories or the seed inventory.

This keeps the seed inventory, target and volume formats unchanged. It remains
an offline local integrity gate: it does not convert weighted WAL, fence a
writer, start HashiCorp Raft, make per-member publication atomic, or provide
cross-host or power-loss evidence.

Verification: `TestPrepareHashiCorpAuthoritySeedMaterializesEveryMemberAndIsIdempotent`
passes with an image-A seed followed by an image-B retry; the retry returns
`ErrMigrationMismatch` and preserves all member digests and inventory bytes.
