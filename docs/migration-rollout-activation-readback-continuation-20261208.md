# Rollout activation readback: exact proof, monotonic post-grant continuation

Status: CLOSED scoped on 2026-12-08. The coordinator no longer rewrites or
rejects its own activation evidence when a legitimately authorized business
write advances the target application after a partial serving grant. This is
same-host real-process evidence, not cross-host, power-loss or formal
performance qualification, and it does not complete the HashiCorp production
hand-off.

## Real counterexample

The prior exact inventory comparison rejected a real leader `ReadBarrier`
because `raft.db` changed after activation. After the raw-store digest was
separated from the immutable identity/bootstrap/snapshot baseline, a second
real failure remained:

```text
HashiCorp target readback changed before serving release
activation proof application cut differs for "auth-1"
proof = Last/Committed/Applied 2/2/2
current = Last/Committed/Applied 3/3/3
```

This was not activation corruption. The test published one exact planned
partial serving authorization, then exercised a real business write before the
final all-member release retry. The persisted activation proof correctly
remains at the historical cut `2`; the current `3` is a legitimate admitted
continuation. Treating the historical proof as a permanently current digest
made a successful recovery path impossible.

## Implemented contract

- A canonical versioned `activation-readback.json` is published beside the
  transition proof.
- Before any exact planned serving authorization exists, the current target
  must reproduce the stored activation evidence byte-for-byte at the semantic
  level: same proof file, completed inventory, logical application cut, raw
  inventory and member bindings. Any drift still fails closed.
- After at least one exact authorization from the immutable serving plan is
  durable, the stored readback remains a historical activation proof. The
  coordinator validates a coherent monotonic continuation instead of
  rewriting it.
- Continuation requires the same cluster/node/peer/incarnation/epoch,
  `Last >= recorded Last`, `Committed >= recorded Committed`,
  `Applied >= recorded Applied`, every recorded domain watermark not to
  regress, no pending tail, `Last == Committed == Applied`, one shared leader,
  and the same identity/bootstrap digests in the current inventory.
- If `Applied` is unchanged, the head hash and combined state digest must also
  be unchanged. If `Applied` advanced, business/Raft/snapshot progress may
  change the head and raw state digest, but identity and bootstrap do not.
- Proof-file replacement, member proof replacement, completed inventory
  mutation, missing/extra/duplicate members, leader/term disagreement,
  application regression, domain regression, pending tails and state drift at
  the unchanged cut all fail closed.

The authorization file is the existing operator-trust boundary. This check
does not authenticate a later business payload, grant serving, claim a quorum,
or replace the serving plan/proof checks.

## Source

- `fs/cluster/authority/hashicorp_activation_readback.go`
- `fs/cluster/authority/hashicorp_activation_readback_test.go`
- `cmd/cluster/migration_rollout_activation_readback.go`
- `cmd/cluster/migration_rollout_transition.go`

## Verification

Real three-process tests on isolated `/srv/compactfs-xfs/disk4` roots:

```text
CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTH_INITIALIZATION_ROLLOUT_ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208 \
  go test ./cmd/auth -run '^TestAuthInitializationTransitionRolloutProcesses$' -count=1 -timeout 25m -v
PASS 8.26s

CGO_ENABLED=0 GOWORK=off COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208 \
  go test ./cmd/server -run '^TestMetaInitializationTransitionRolloutProcesses$' -count=1 -timeout 25m -v
PASS 9.50s
```

The Auth run reached and passed `release_pending` after actual business
advancement, then completed serving. The Meta run independently passed the
same public state-8 path. Focused negative tests cover the continuation
matrix. Affected packages, `go test ./...`, `go vet ./...` and the pure-Go
`-trimpath` binary build passed; focused race runs passed for
`fs/cluster/authority` and `cmd/cluster`.

These checks use loopback multi-process targets and same-host filesystems.
They do not prove cross-host networking, physical power loss, a complete
operator drain, production migration execution or formal performance.
