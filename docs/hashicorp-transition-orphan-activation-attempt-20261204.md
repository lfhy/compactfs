# HashiCorp state8 orphan activation-attempt rollback guard（2026-12-04）

state8 rollback preflight now checks each destination and quarantine member root for the activation attempt marker in addition to release and Complete. An attempt marker is written before the activation callback; a copied, truncated, or otherwise orphaned marker must therefore not be treated as a zero-write fresh root.

Any present or unreadable marker returns `ErrMigrationRolloutState` before rollback proof, external commands, or quarantine rename. The regression uses isolated destination/quarantine roots and verifies the marker bytes remain unchanged. Normal activation attempts also require the matching release marker; this guard covers malformed or partial artifacts that release/Complete checks cannot identify.

This is a local fail-closed rollback boundary. It does not provide started fenced rollback, operator drain/fence, cross-directory atomicity, cross-host, power-loss, or formal performance qualification.
