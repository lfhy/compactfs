# Started rollback completion marker loader

`cmd/cluster.LoadMigrationStartedRollbackTargetCompletions` loads a caller-supplied set of per-member completion directories using the fixed Authority marker name. It rejects empty bindings and directory path components that are symlinks, then delegates regular-file, `O_NOFOLLOW`, size, duplicate-key, canonical-JSON, timestamp and digest validation to `LoadHashiCorpTargetStopCompletion`.

`BuildMigrationStartedRollbackTargetProofFromCompletionFiles` composes that read-only loader with the completion-to-proof adapter. The caller still supplies member identity, stop-intent digest, target identity and pre-stop frontier, and the marker must contain a caller-collected post-stop inventory digest. File presence and a successful decode do not prove a live target stopped, drained, or authorized; owner/target lifecycle, Authority End and quarantine remain executor callbacks.

The disk4-only regression publishes two canonical markers, loads them in reverse order, verifies canonical proof output, and rejects empty, missing, symlinked and mismatched bindings. No `/data1` path is used.
