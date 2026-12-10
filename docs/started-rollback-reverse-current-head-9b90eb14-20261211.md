# Started-rollback → reverse → weighted serving at HEAD 9b90eb14

Date: 2026-12-11

## Scope

This is one continuous same-host lifecycle on clean HEAD
`9b90eb14fc3cc63c7ac57ad2c89d6d1fdaa291a2`, using a product ELF built from
that source:

```text
/srv/compactfs-xfs/disk2/mw-head-9b90eb14/compactfs
sha256 4e81eb2dc4e81e8d40c82e406e0f1eeaf2dcc9e0bc31e8b412bee1be78f5ac9a
```

The command exercised the existing opt-in migration, full started-rollback
and reverse lanes together:

```bash
root=$(mktemp -d /srv/compactfs-xfs/disk4/meta-sr-current-9b90eb14-XXXXXX)
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
COMPACTFS_META_STARTED_ROLLBACK_FULL=1 \
COMPACTFS_META_STARTED_ROLLBACK_REVERSE=1 \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/srv/compactfs-xfs/disk2/mw-head-9b90eb14/compactfs \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT="$root" \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaInitializationTransitionProductRolloutProcesses$' \
  -count=1 -v -timeout=25m
```

## Result

```text
PASS: TestMetaInitializationTransitionProductRolloutProcesses (15.92s)
ok github.com/lfhy/compactfs/cmd/server 15.945s
```

Evidence root:

```text
/srv/compactfs-xfs/disk4/meta-sr-current-9b90eb14-VjHsD1
run: meta-initialization-rollout-973120909
```

Raw log:

```text
/srv/compactfs-xfs/disk4/meta-sr-current-9b90eb14.1796929289.log
sha256 4c485a3e55bd20704ff078cf5ffed78b06540553aab3628fb1bf84459b53c25b
```

The run completed all of the following in one lifecycle:

- Product CLI preflight traversed `prepared`, `fencing`, `starting`,
  `target_confirming`, `release_pending` and `serving`.
- A real held Meta capture recorded no serving grant; the joint transition
  stayed at `source/control/effects/no-attempt` in the same window.
- Started-rollback fence and Begin recorded operation
  `aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` at cut 35, term 4, checkpoint
  `owner_drained`.
- The coordinator was SIGKILLed after only `meta-1` stopped while two held
  targets were still serving; its replacement recovered from the durable
  marker, stopped the remaining targets, and was SIGKILLed again before proof.
- The offline owner-proof retry was a byte-preserving no-op; target proof was
  recorded after all three target stops.
- Three whole-root control copies elected `meta-3` at term 5. Control-bound
  quarantine and exact End reached `closed`; the post-closed control roots
  reopened as full Meta at `meta-1` term 6, cut 39, and served pre-cut reads,
  a new write, exact fence clear and absence of the ended token.
- The original weighted source stayed byte-identical and fenced at cut 6. It
  was not silently resumed.
- The stopped HashiCorp control members agreed at cut 45, epoch 9, head
  `5003c5e07f392a9cf1e96b6e468a9513`, with native maxima
  `namespace=44 placement=43 writer-lease=45`.
- Reverse prepare/replay and copied Data gate advancement reached real
  weighted serving at epoch 10. All three retained files read back; the new
  file committed at cut 59.
- `meta-3` was SIGKILLed; replacement `meta-2` won at term 3 and read the
  three files again.

## Boundaries

This is same-host loopback multi-process evidence. It does not qualify
cross-physical-host operation, physical power loss, torn writes, 24-hour
retention, K8s/operator choreography, HSM/KMS or formal performance. The
production default remains `weighted-raft`; HashiCorp remains explicit opt-in.
