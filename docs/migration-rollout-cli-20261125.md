# Migration rollout CLI (2026-11-25)

The operator entry point is:

```text
cpfs server migration-rollout step [flags]
cpfs server migration-rollout rollback [flags]
```

Both actions call the shared `cmd/cluster.MigrationRollout`. The required
flags are `--state`, `--authority-source`, `--authority-destination`,
`--native-manifest`, `--native-destination`, `--authority-quarantine`,
`--native-quarantine`, `--destination-engine`, `--destination-version`,
`--stop-command`, `--fence-command`, `--start-command`, `--confirm-command`,
and `--rollback-command`. Command values are JSON argv arrays, for example
`["/usr/local/sbin/cpfs-fence","--migration-id"]`; they are executed directly
without a shell. `--timeout` bounds the operation and defaults to five minutes.

The same values can be kept in the normal TOML configuration under
`[cluster.migration_rollout]`, using snake-case keys such as
`authority_source`, `destination_engine`, and `confirm_command`. An explicit
CLI value overrides the TOML value. The CLI expands `~` in filesystem paths and
rejects shell/no-op command basenames.

When `--destination-engine=hashicorp-raft`, also provide
`--hashicorp-target-manifest`, `--hashicorp-target-inventory`, and
`--hashicorp-target-state-dirs`. The first two are canonical JSON records. The
last is a bounded canonical JSON object mapping each target NodeID to its
already materialized state directory. The controller re-inspects all member
directories before every resume/start/target-proof transition and stores the
target migration ID and digest in durable rollout state.

Each successful invocation emits JSON with `action`, `done`, `exists`, and a
status containing migration IDs (including the HashiCorp target ID/digest when
applicable), destination engine/version, phase, update time, and (after target
confirmation) the proof SHA-256. The command does not
start or stop a service itself; the supplied argv owns that lifecycle and must
be idempotent for `CPFS_MIGRATION_ID`. The rollout controller still requires
canonical target/rollback proof and makes no cross-host, power-loss, or
cross-directory atomicity claim. See
[the controller contract](migration-rollout-controller-20261125.md).
