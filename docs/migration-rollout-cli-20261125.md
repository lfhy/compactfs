2026-11-26 `migration-fence fence` can consume the coordinator's fencing environment directly: it selects the service-specific evidence path and checks phase plus migration/authority/native IDs before publishing. The command still does not perform stop/start or native drain. See [rollout binding](migration-fence-rollout-binding-20261126.md).

# Migration rollout CLI (2026-11-25)

The operator entry point is:

```text
cpfs server migration-rollout step [flags]
cpfs server migration-rollout rollback [flags]
```

Both actions call the shared `cmd/cluster.MigrationRollout`. The required
flags are `--state`, `--authority-source`, `--authority-destination`,
`--native-manifest`, `--native-destination`, `--authority-quarantine`,
`--native-quarantine`, `--meta-quiesce-evidence`, `--auth-quiesce-evidence`,
`--native-drain-evidence`, `--destination-engine`, `--destination-version`,
`--stop-command`, `--fence-command`, `--start-command`, `--confirm-command`,
and `--rollback-command`. Command values are JSON argv arrays, for example
`["/usr/local/sbin/cpfs-fence","--migration-id"]`; they are executed directly
without a shell. `--timeout` bounds the operation and defaults to five minutes.

The three evidence flags are distinct bounded regular-file paths. The
confirm/rollback command receives them as `CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH`,
`CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH`, and
`CPFS_MIGRATION_NATIVE_DRAIN_EVIDENCE_PATH`, writes the operator-owned evidence,
and emits matching lowercase SHA-256 digests in the proof. The coordinator reads
the files again before serving or quarantine; missing files, symlinks, changes,
or mismatched hashes fail closed. The bytes are evidence inputs, not a claim that
the coordinator itself performed quiesce, fencing, native migration, or a
cross-host/power-loss test.

The same values can be kept in the normal TOML configuration under
`[cluster.migration_rollout]`, using snake-case keys such as
`authority_source`, `destination_engine`, and `confirm_command`. An explicit
CLI value overrides the TOML value. The CLI expands `~` in filesystem paths and
rejects shell/no-op command basenames.

When `--destination-engine=hashicorp-raft`, also provide
`--hashicorp-target-manifest`, `--hashicorp-target-inventory`,
`--hashicorp-target-state-dirs`, and `--hashicorp-target-quarantine`. The first
two are canonical JSON records. The state map is a bounded canonical JSON
object mapping each target NodeID to its destination state directory. To have
the durable coordinator materialize target state after the old writer is
stopped and fenced, also provide `--hashicorp-target-source-inventory` and
`--hashicorp-target-source-state-dirs`; the latter uses the same canonical map
format. The coordinator re-inspects source and destination members, publishes
the destination inventory before `start-command`, binds the source inventory
SHA-256 into durable rollout state, and quarantines target state
before Authority/native rollback. A restart retries the idempotent per-member
operation; it is not a cross-directory transaction.

Each successful invocation emits JSON with `action`, `done`, `exists`, and a
status containing migration IDs (including the HashiCorp target ID/digest when
applicable), destination engine/version, phase, update time, and (after target
confirmation) the proof SHA-256. The command does not
start or stop a service itself; the supplied argv owns that lifecycle and must
be idempotent for `CPFS_MIGRATION_ID`. The rollout controller still requires
canonical target/rollback proof and makes no cross-host, power-loss, or
cross-directory atomicity claim. See
[the controller contract](migration-rollout-controller-20261125.md).

The weighted-to-HashiCorp legacy lane may additionally provide
`--hashicorp-source-capture` (TOML `hashicorp_source_capture`). The bounded
capture is checked against the exact source manifest, membership sidecar,
native migration ID and durable fence before state v9 is written; its SHA-256
is retained and rechecked on resume/status/rollback. This option is rejected
for scoped service, conversion-receipt, or first-start/state8 lanes and does
not perform owner drain or serving authorization.
