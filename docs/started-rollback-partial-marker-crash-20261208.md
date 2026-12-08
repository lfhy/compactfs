# Started-rollback: partial stopped-marker coordinator crash

Date: 2026-12-08
Scope: same-host real product ELF, three Meta targets + three RF3 Data members

## Question

The existing started-rollback crash evidence only covered the window where the
real `started-rollback-target-proof` coordinator is SIGKILLed **after all three**
target-stop RPCs stopped their Meta processes and each target published its own
`target_stop_stopped` marker. The untested production window was the opposite
extreme: the coordinator dies after **exactly one** member stopped, while the
other two real targets are still serving and have never seen a stop request.

Two claims had to be measured rather than assumed:

1. A resumed coordinator recovers the already-stopped member from its
   target-owned marker **without redialing** that member (its endpoint is dead).
2. The same resumed coordinator can still stop the two members that never
   received a request, produces exactly one completion per member, and does not
   invent completions or proof.

## Fixture

`cmd/server/migration_started_rollback_full_process_linux_test.go`, invoked by
`TestMetaInitializationTransitionProductRolloutProcesses` with
`COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1` and
`COMPACTFS_META_STARTED_ROLLBACK_FULL=1` on an isolated disk4 root.

The run now executes three crash windows inside one real lifecycle:

1. **Partial marker.** The fixture queries `/replicaz` on all three served
   members, requires the configured Authority endpoint to be the serving
   leader, and picks a **non-leader** as the only target allowed to stop. The
   other two members' `runtime.members[].endpoint` values point at test-owned
   TCP listeners that accept the authenticated dial and then never forward it,
   so those real targets keep serving with no stop request, no accepted marker
   and no stopped marker. The coordinator is SIGKILLed as soon as the victim's
   process exits and its target-owned stopped marker exists.
2. **All stopped, pre-proof.** The fixture closes the hold listeners, rewrites
   only `runtime.members[].endpoint` back to the real endpoints (request
   identity, intents and completion directories unchanged), and re-runs the
   product. The resumed coordinator must recover the victim from its marker and
   stop the two remaining targets. It is SIGKILLed again once all three
   markers exist but before the post-stop inventory, completions, target proof
   or checkpoint write.
3. **Offline recovery.** With every target stopped the Authority writer is
   gone, so the third invocation rebuilds completions, the post-stop inventory
   and the target proof offline from the durable stopped state. The run then
   continues to whole-root control copies, three control-only processes,
   proof-bound quarantine, End and `closed`.

## Observed result

PASS 13.22s at
`/srv/compactfs-xfs/disk4/mw-startrb-partial-20261208/meta-initialization-rollout-2107248995`
with product ELF SHA-256 `390c48be02d3118cd69c45904f166f5def885f15f010745f45c224b332eeeadf`.
`-count=2` also passed (22.881s).

* The partial victim was `meta-2`, selected only after querying every served
  member and confirming the configured Authority endpoint was the actual
  leader; the victim is by construction a non-leader, so the live Authority
  keeps quorum and the resumed product takes the **online** path, not the
  offline one.
* After the first SIGKILL: checkpoint `owner_drained`, no target proof, no
  completion file in any completion directory, victim's stopped marker the only
  one on disk, both held nodes still alive and serving.
* After the second invocation: all three stopped markers exist exactly once;
  the victim's marker bytes were byte-identical before and after (its endpoint
  was the already-dead original, so a redial would have failed), and the
  coordinator was killed before target proof.
* Third invocation rebuilt the completions and target proof offline and the
  lifecycle reached `closed`; the post-stop inventory digest was
  `57a95e3865e7bdd163a561cfaabd2b80bd6b90f6a8e0849f2f7eb439b891876b`.

## Limits

* Same-host loopback with an injected transport hold. The hold is a test-owned
  listener that never forwards; it is operator-network behaviour, not a second
  host, and it is not a partition test.
* SIGKILL of a coordinator process. Not power loss, not filesystem torn writes,
  not a production supervisor/operator drain.
* The unheld member's stop is the real target-stop RPC, but the "held" members
  are stopped only after the fixture re-points their endpoints. The product
  never learns that a transport was held.
* Cross-host, physical power loss, production drain and formal performance stay
  OPEN inside this scope.

