# Meta admin mutation audit log

2026-12-09. Scope: `cmd/server` Meta process, same-host mechanism tests. This is
an audit trail for high-risk admin RPCs, not dual-control approval, remote
syslog shipping, tamper-evident storage or a production compliance
qualification.

## Behavior

`compactfs server meta --audit-log <path>` (TOML `meta.audit.log`) opens one
append-only regular file with mode 0600. On Linux the open uses `O_NOFOLLOW` and
the opened file must be regular; a symlink, FIFO, directory or missing parent
directory fails Meta startup before serving. The same sink is installed by
`--authority-control-only`: recovery-only migration administration must not
silently ignore the audit flag just because the serving plane is absent.

Each audited RPC writes two JSONL records, each followed by `fsync`:

1. `phase=begin, outcome=allowed` before the handler is invoked. If this write
   fails, the handler is not called and the RPC returns `unavailable`.
2. `phase=end, outcome=ok|error, code=<rpc code>, duration_ms=<n>` after the
   handler returns. If this write fails, the RPC returns `unavailable` with an
   explicit "operation outcome is not proven" message; the mutation may already
   have applied and the caller must reconcile through status, not blind retry.

The record contains UTC time, Meta node ID, principal ID, sorted roles, method,
request SHA-256, phase, outcome, RPC error code and duration. It deliberately
never stores the raw request: `authority.membership.certificate` carries a
private key in its request body. Denied calls to audited methods are recorded
too, so permission failures are visible. Read-only methods such as
`authority.membership.config`, `authority.serving_drain.status` and
`node.heartbeat` are not audited.

Audited methods: membership plan/certificate/add/remove, migration fence/clear/
operation/proof/capture, deletion-fence end, HashiCorp target stop, serving-drain
begin/begin-under-migration/end and internal forward, Authority snapshot create,
Raft WAL compaction, `authority.maintenance`, `backup.create`,
`backup.namespace.create` and all `writerlease.*` methods.

## Verification

- `TestMetaAuditHandlerWritesSyncedIntentBeforeAdminMutation` proves the next
  handler can already read the begin record, the end record binds the same
  request digest, node/principal/roles are present and the raw payload is not
  written.
- `TestMetaAuditHandlerRejectsBeforeMutationWhenIntentWriteFails` proves a
  closed audit sink prevents the handler from running.
- `TestMetaAuditHandlerReportsUnprovenResultAppendFailure` proves a failed end
  record is reported as an unproven outcome while the begin record remains.
- `TestMetaAuthorityControlOnlyServesExactFencedEnd` additionally starts the
  control-only runner with `--audit-log` and requires the successful exact
  migration-operation End to produce a durable `end/ok` audit record.
- `TestMetaAuditHandlerSkipsNonAuditedMethodsAndRecordsDeniedAttempts` proves
  read-only/non-audited methods bypass the sink and non-admin audited attempts
  produce an error record with `permission_denied`.
- `TestOpenMetaAuditLoggerRejectsSymlink` proves Linux symlink rejection without
  modifying the target.

## Boundaries

- Per-process local file; it is not replicated to other Meta members and does
  not survive deletion by a local root. There is no hash chain, remote syslog,
  log rotation or retention policy in this step.
- It records who called and what request digest/method was attempted, but it is
  not dual control: one admin key can still perform every operation. Two-person
  approval, external identity/HSM policy and Kubernetes/operator audit shipping
  remain OPEN.
- It does not change consensus, lease/fence, RF3, Sync, volume format or any
  confirmation boundary. Cross-host, physical power loss, 24h retention and
  formal performance remain external blockers.
