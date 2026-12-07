# Started-rollback quarantine batch boundary (2026-12-07)

The HashiCorp started-rollback quarantine adapter now accepts the complete pending member proof set. It reloads and hashes the target manifest, Authority manifest and rollback inventory once per executor attempt, then invokes the existing all-member quarantine helper once. The executor records all pending member IDs only after that callback succeeds; a failed partial rename or checkpoint write retries the idempotent helper on the next attempt, so no cross-attempt cache skips drift checks.

The per-member callback remains available for callers that need partial checkpoint progress. The server started-rollback assembly uses the batch callback, removing repeated full inventory scans and whole-root preflights for each member while preserving the Authority hold, target proof checks and End ordering. This is a bounded local orchestration optimization, not a cross-directory atomicity, cross-host, power-loss or formal throughput qualification.

Normal and race tests cover a three-member batch, idempotent retry, partial member checkpoint recovery and the existing per-member fallback.
