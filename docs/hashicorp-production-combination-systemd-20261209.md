# HashiCorp production combination under systemd

2026-12-09. Scope: same-host Linux, real product ELF, four Meta members and
three RF3 Data members running as systemd transient units. This combines the
HashiCorp membership approval, local admin audit, certificate rotation,
dynamic AddVoter/RemoveServer, direct/session fencing and leader-kill/recovery
paths in one product lifecycle. It is not Kubernetes/operator choreography,
cross-host transport, physical power loss, 24-hour retention or formal
performance evidence.

## What runs

`TestMetaHashiCorpMembershipRealProcess` runs with:

```bash
COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 \
CPFS_META_RESTART_BINARY=/path/to/compactfs \
CPFS_META_MEMBERSHIP_APPROVAL=1 \
CPFS_META_SYSTEMD_SUPERVISOR=1 \
CPFS_META_HASHICORP_MEMBERSHIP_KEEP=1 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpMembershipRealProcess$' -count=1 -v -timeout=15m
```

Every Meta now receives `--audit-log <root>/<member>-audit.jsonl`. The
lifecycle covers:

1. Three-voter bootstrap from membership plan revision 1 and join of
   `meta-4`, committed through the Raft configuration log.
2. Two-principal approval for AddVoter; the four-voter write/read baseline.
3. A held direct writerlease with an uncommitted RF3 publish, SIGKILL of the
   serving leader, stale approval-token rejection by the replacement, old
   session/handle `EBADF`, old commit `ESTALE`, replacement mapping readback.
4. Restart and catch-up of the killed leader; the same old approval token is
   rejected again after restart.
5. Online plan revision 2 on every survivor, removal of `meta-3` through
   `RemoveServer`, write/read on the reduced three-voter set.
6. Plan revisions 3 (old+new certificates) and 4 (new-only), per-process
   certificate rotation through the admin RPC, atomic startup-file replacement,
   leader SIGKILL and same-root restart with the new leaf.
7. Successful audit records for `authority.membership.approve`, `.plan`,
   `.add`, `.remove` and `.certificate` across the Meta processes.

## Verification

- `-count=1` PASS 11.20 s.
- Product ELF SHA-256:
  `d977b29ce2f6449ae9101174c9be90bb87c6fc050fd32e6caacf6fc9dc4289f7`.
- Evidence root:
  `/srv/compactfs-xfs/disk4/hashicorp-membership-sysd-20261209a/compactfs-hashicorp-membership-2586742517`.
- `systemd-units.log`: 10 unit starts, every MainPID `ppid=1` and every
  invocation ID distinct: initial 4 Meta + 3 Data, direct-restart meta-1,
  restarted meta-4, certificate-restarted meta-1.
- Audit counts: approve 30, plan 9, add 1, remove 1, certificate 3,
  writerlease.list 4. The audit files are local per-Meta append-only JSONL, not
  remote or tamper-evident storage.

## Boundaries kept OPEN

- Approval state is per-process memory, bounded and discarded on restart. This
  is a local two-principal gate, not distributed dual control or HSM/KMS policy.
- The audit sink is local JSONL without remote shipping, rotation, retention or
  a hash chain. It is not a compliance or non-repudiation qualification.
- Systemd transient units are a same-host service manager. They are not a
  Kubernetes/operator rollout, and the test owns the stop/kill/restart order.
- Cross-physical-host transport, physical power loss, torn writes, 24-hour
  retention and formal performance remain external blockers.
- Started-rollback is covered by the separate source-capture systemd lifecycle;
  this record does not claim one single chain containing every production
  operation.

