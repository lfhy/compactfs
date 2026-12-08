# Named initialization-transition config rejections (2026-12-08)

The first real product-ELF started-rollback rehearsal failed the rollout config
preflight with the bare sentinel text `migration rollout rejected`. Several
independent rejections in `cmd/cluster/migration_rollout_transition_config.go`
returned `ErrMigrationRollout` without the field or path that caused them, so
the failing CLI input could not be identified from the process stderr.

Each required path is now normalized through a named record
(`state`, `authority_source`, `source_membership_evidence`, ...), map entries
report the member id, and output checks name the logical output
(`activation_intent`, `proof`, `serving_release_plan`, ...). Empty path,
`filepath.Abs` failure and filesystem-root resolution have separate messages.
Endpoint and root-map mismatches now report the counts and missing member.

This is diagnostics only: accepted and rejected inputs are unchanged, and all
existing `cmd/cluster` tests pass. The message immediately identified that the
probe omitted `--hashicorp-source-membership`, which the real conversion config
requires; that input is now supplied by the probe. The next failure was the
started-rollback baseline inventory, recorded separately.

Scope: config validation messages and same-host tests. No new durability or
cross-host claim.
