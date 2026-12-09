# Four-member migrated HashiCorp started-rollback lifecycle

Date: 2026-12-09 (updated)
Base: `9280f225` (main)
Worktree: `/root/compactfs-startedrb4`

## Scope

This record closes the scoped gap "started-rollback of a migrated three-member
HashiCorp target after an online AddVoter, over all four effective voters".
The regression starts from the real migrated three-member target built by
`runMetaFirstStartServingWeightedToHashiCorpProcesses`, drives the real admin
`authority.membership.add` RPC for `meta-4`, performs the four-process cold
restart, and then runs the complete started-rollback lifecycle over the four
live members:

1. publish a revision-1 membership plan with bootstrap members `meta-1..3`
   and target members `meta-1..4`, each carrying `PeerNodeID`, `Incarnation`
   and `Epoch`;
2. start `meta-1..3` from the real migrated target roots with
   `--hashicorp-membership-plan`, start an empty-root `meta-4` with
   `--hashicorp-join-existing` and the same plan; `hashicorp-target.json`
   remains the immutable three-member version-1 manifest;
3. commit the fourth voter through the product RPC and restart all four
   processes cleanly; verify committed membership is four and a write/read
   succeeds;
4. pre-cut write, started-rollback prepare/fence/begin, owner drain;
5. real target stop + target proof with two coordinator SIGKILL windows;
6. four whole-root control copies, four real control-only processes,
   control-bound quarantine, control-bound End to `closed`;
7. restart the full four-member Meta from the control roots, clear the exact
   ended fence, read the pre-cut files back, write/read a new file, and require
   the ended operation token to be absent and non-reusable.

The immutable target and conversion receipt stay three-member. Only the
derived version-2 rollback target and the byte-exact live membership plan
describe four members.

## Effective-target and plan binding

`fs/cluster/authority/hashicorp_rollback_target_manifest.go` derives a
version-2 target from the immutable version-1 target plus the exact live
membership plan. The derived target contains:

- `StaticMembers`: the original three member identities, used for the original
  engine/configuration digest;
- `SourceTargetDigest`: the exact source version-1 target digest;
- `MembershipPlanRevision` and `MembershipPlanDigest`: the live plan binding;
- the effective `Members`: four members for started-rollback collection.

`cmd/cluster/migration_rollout_started_rollback_plan.go` publishes the operator
plan with a canonical JSON format and a `MembershipPlanSHA256` byte-exact file
binding. `migration_rollout_started_rollback_binding.go` reloads the immutable
target, the live membership plan file and the rollback plan before every
started-rollback action; any missing, extra, aliased, overlapping, re-derived
or byte-drifted member fails closed before target stop, control copy,
quarantine or End.

The set semantics were extended at the action boundaries rather than by
rewriting the target:

- target identity/static configuration remains the three-member immutable
  manifest;
- live plan effective membership is four;
- target inventory, stop completions, target proof, control manifest,
  control-only membership, quarantine and End all use the four-member
  effective set;
- plan removal keeps the original three-member path and does not rewrite
  `hashicorp-target.json`;
- version-1 target manifests and existing inventories are unchanged.

`HashiCorpTargetStateRecord.BootstrapState` distinguishes the original
migrated members (`complete`) from a plan-added joiner whose first durable
state arrived through `InstallSnapshot` (`absent`); version-1 inventory JSON
without the field remains canonical. A plan-added member is required to have
no static bootstrap marker; a later appearing marker is drift.

## Real product bug found and fixed

Control-only cold start of the four copied roots failed with:

```text
startup install control contradicts its application cut
```

The fence-install Raft command was proposed by `meta-4`, the plan-added voter
that won leadership after AddVoter. Startup replay validated the command
source only against the immutable three-member `Hashicorp.Members`, so a
legitimate plan-added source was rejected.

Fix: `(*Authority).hashicorpControlSourceMember(nodeID)` now resolves a source
identity from the live plan's `Members`/`PreviousMembers` when a plan is
present, and from the static members otherwise. It is used by
`validateStartupControlTail` in `snapshot_startup_replay.go` and
`verifyDurableInstallCut` in `hashicorp_durable_verification.go`. Static and
no-plan behavior is unchanged.

Regression tests:

- `TestStartupInstallControlAcceptsPlanAddedFenceSource`
- `TestStartupControlSourceMemberUsesPlanHistory`

## Verification

Product binaries (same worktree build):

- normal: `/srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/compactfs-startedrb4-run12`
  SHA-256 `d73bb3ffd4823493028b5385f312e1c8b80e2973607a90eefd47cbdb780cc233`
- race: `/srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/compactfs-startedrb4-run14-race`
  SHA-256 `38393e52e6f8b2f9d79eecd2d1917cec9b7f54b26a3381e8023c92377fd7e9ee`

Exact normal command:

```bash
CGO_ENABLED=0 GOWORK=off go build -o /srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/compactfs-startedrb4-run12 .
COMPACTFS_META_MIGRATED_STARTED_ROLLBACK=1 \
COMPACTFS_META_FIRST_START_SERVING_ROOT=/srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/run12-20261209 \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/compactfs-startedrb4-run12 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server/ \
  -run '^TestMetaMigratedHashiCorpStartedRollbackProcesses$' -count=1 -v -timeout 40m
```

Race command: build the ELF with `CGO_ENABLED=1 GOWORK=off go build -race`, then
run the same test with `CGO_ENABLED=1 GOWORK=off go test -race`.

Observed PASS:

- run12 normal `PASS 10.70s`, effective leader `meta-2` term 4, control
  leader `meta-3` term 5, post-closed serving leader `meta-1` term 6 cut 51;
- run13 normal `PASS 11.23s`, effective leader `meta-2` term 4, control
  leader `meta-2` term 5, post-closed serving leader `meta-4` term 6 cut 51;
- run14 race `PASS 52.29s`, effective leader `meta-4` term 4, control
  leader `meta-3` term 5, post-closed serving leader `meta-2` term 6 cut 51.

Retained evidence roots:

- `/srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/run12-20261209/meta-first-start-serving-4227087160/`
- `/srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/run13-20261209/meta-first-start-serving-1906258356/`
- `/srv/compactfs-xfs/disk4/mw-addvoter4-startedrb4-20261209/run14-20261209/meta-first-start-serving-1317251674/`

Key files in each root:

- `migrated-addvoter-started-rollback-evidence.json`
- `started-rollback-full-lifecycle.json`
- `started-rollback-control-manifest.json`
- `started-rollback-control-{meta-1..4}.log`
- target-stop intents/markers/completions, inventory/proof and quarantine
  digests.

Focused gates:

- `go test ./cmd/cluster -run 'TestHashiCorpStartedRollbackPlan' -count=1`
- `go test ./fs/cluster/authority -run 'TestHashiCorpRollbackTarget|TestStartupInstallControl|TestStartupControlSourceMember' -count=1`
- `go test ./utils/hashicorpraft -run 'TestSnapshotStore' -count=1`
- race: `cmd/cluster` 1.257s, `fs/cluster/authority` 1.478s,
  `utils/hashicorpraft` 1.666s, `cmd/server` started-rollback unit 3.310s.
- full repository: `CGO_ENABLED=0 GOWORK=off go test ./... -count=1 -timeout 60m`
  passed; `go vet ./...` and `CGO_ENABLED=0 GOWORK=off go build ./...` passed.

## Mainline replay (2026-12-09)

After cherry-picking the five commits onto `main` above the runtime certificate
rotation work, the same product test was rerun from the mainline tree with
binary SHA-256 `b16166ee5c2b54c26518e8d2013634ffea29ef78f708b1ee55e4a2e34a8d4b72`:

- `TestMetaMigratedHashiCorpStartedRollbackProcesses` PASS 10.58s;
- leader `meta-2` term 4, four effective members `[meta-1 meta-2 meta-3 meta-4]`,
  plan `5af5f1a0...`, target `f0ecb49e...`;
- fence cut 47, checkpoint `owner_drained`, operator snapshot generation 2
  index 326; four control-only processes at term 5; post-closed serving from
  control roots at term 6 cut 51; pre-cut reads and new write succeeded;
  ended token absent;
- evidence root
  `/srv/compactfs-xfs/disk4/mw-startedrb-main-20261209/run/meta-first-start-serving-1032219291/`.

This replay is still same-host loopback process evidence, not cross-host or
physical power loss.

## Boundaries

This is same-host loopback real-product process evidence. The two SIGKILL
windows are coordinator process kills with the real target-stop RPC and
durable markers; they are not physical power loss. The record does not claim:

- cross-host networking or failure domains;
- physical power loss or torn writes;
- 24-hour retention;
- production Kubernetes/operator supervision or approval/audit;
- formal performance/throughput;
- generalized started-rollback choreography beyond four members (the control
  set semantics were exercised at four, not N).
