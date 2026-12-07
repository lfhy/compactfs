# Started-rollback operation/intent artifact generator (2026-12-07)

`PrepareStartedRollbackArtifacts` now provides the product-owned hand-off for a started rollback: it validates the current durable rollout state and authenticated source-fence digest, creates or reloads one canonical no-replace operation artifact, calls the caller-owned authenticated Authority Begin, and binds the live result into durable started-rollback intent with `HoldStarted`. If Begin loses its response, the retained operation file is reused with the same token; existing intent/artifact drift fails closed.

The API requires explicit target-state, Authority-destination and quarantine-map digests. It does not infer paths, generate owner-drain proof, stop target members, create helper processes, quarantine roots or call End. A successful Authority Begin followed by local publication failure intentionally leaves the hold for explicit recovery.

The real weighted Authority fixture covers operation publication, live Begin, durable intent binding and same-token retry. This is same-host preparation evidence only; full CLI lifecycle, cross-directory atomicity, cross-host and power-loss qualification remain open.
