# Started rollback completion consumer

`StartedRollbackExecutor` now accepts exactly one target evidence source. The existing `TargetProof` callback remains available for callers that already produce a strict proof. A new `TargetCompletions` callback instead returns every caller-owned `HashiCorpTargetStopCompletion`, and the executor calls `BuildMigrationStartedRollbackTargetProofFromCompletions` with its configured target identity and pre-stop frontier before validating the proof against the live Authority operation and writing the durable checkpoint.

Both sources cannot be configured at once, and neither source is accepted. Completion markers are still caller-owned evidence: the executor does not stop or wait for targets, collect inventory, or infer a real readback from an exit status. The callback must provide inventory digests and a frontier that were obtained by an authenticated target lifecycle producer. The existing owner-drain, Authority Begin/Status/End, per-member quarantine and retry ordering remains unchanged.

The executor retry regression now uses the completion path, and a focused test rejects ambiguous or missing target evidence sources. This is same-host coordinator evidence only; production Meta/Auth owner/target assembly, cross-directory atomicity, cross-host, power-loss and formal performance remain open.
