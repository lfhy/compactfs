# Migration rollout read-only preflight (2026-12-10)

## Scope

This step adds an operator preflight for the durable weighted-to-HashiCorp
migration rollout. It is a state-read-only query: it takes the same shared
rollout ownership lock as `Step` and `Rollback`, revalidates the inputs that the
next action will consume, and reports the legal next action. It does not run
`Stop`, `Fence`, `Start`, `Confirm`, `Rollback`, or any target lifecycle RPC
that mutates state. The ownership lock uses the existing `<state>.lock` file.

The implementation is:

- `cmd/cluster/migration_rollout_preflight.go`:
  `MigrationRollout.Preflight(ctx)` and the versioned
  `compactfs-migration-rollout-preflight` v1 result;
- `cmd/server/migration_rollout.go`:
  `server migration-rollout preflight`;
- `cmd/server/initialization_transition_coordinator_process_linux_test.go`:
  the real product CLI calls preflight before every rollout step.

The rollout state and every evidence artifact are unchanged by a preflight.
The command emits only identity/status fields that `Status` already exposes;
RPC credentials are not serialized.

## Behavior

With no state file, preflight validates the prepared Authority/native bundle,
source state and membership, source capture, and any configured initialization
transition source package. It returns `next_action=step` and does not establish
the migration identity.

With a state file, preflight revalidates the immutable state/config binding and
the phase-appropriate evidence. The action mapping is:

| Durable phase | `next_action` | Legacy offline `rollback_allowed` |
| --- | --- | --- |
| `prepared`, `stopping`, `fencing`, `starting` | `step` | yes while no start/serving evidence exists |
| `target_confirming`, `release_pending` | `step` | no |
| `rollback_in_progress` | `rollback` | yes only if the legacy rollback gate passes |
| `serving` | `none` | no |
| `rolled_back` | `none` | no |

`rollback_allowed` is deliberately stricter than the command surface. Once
`StartAttempted` is durable, a serving-held generation exists, a started
rollback intent exists, or target serving began, the preflight reports false
and explains that the fenced started-rollback executor is required. This
prevents an operator from reading a pending phase as proof that the target
never wrote.

A malformed state, drifted target manifest, missing source evidence, or
unsupported phase fails closed before any rollout transition. A failed
preflight does not write rollout state.

## Verification

Unit and CLI coverage:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server \
  -run 'TestMigrationRolloutPreflight|TestMigrationRolloutCLIParsesPreflight' -count=1
ok cmd/cluster 0.071s
ok cmd/server  0.018s

CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster ./cmd/server \
  -run 'TestMigrationRolloutPreflight|TestMigrationRolloutCLIParsesPreflight' -count=1
ok cmd/cluster 1.188s
ok cmd/server  1.094s
```

The unit tests prove that a missing state remains missing, a prepared state
stays byte-identical, state drift fails without a write, and the phase/action
matrix is exhaustive for the known phases.

The real same-host product lane builds ELF
`92f7d50ba0540a9f7ee5a6c00aaf6677302ccbc28e44844ca76ed71a9ffb3fb1`.
With `CPFS_META_ROLLOUT_PRODUCT_BINARY` set, the product executable was invoked
before every coordinator step. `-count=2` passed in 8.77s and 9.33s (package
18.123s). The observed transitions were:

```text
missing          next=step   rollback_allowed=false
prepared         next=step   rollback_allowed=true
fencing          next=step   rollback_allowed=true
starting         next=step   rollback_allowed=true
target_confirming next=step  rollback_allowed=false
release_pending  next=step   rollback_allowed=false
serving          next=none   rollback_allowed=false
```

Evidence is retained under:

`/srv/compactfs-xfs/disk4/mw-prodrollout-preflight-final-20261210.LnTGBy/`

The two product state8 lifecycle runs reached real target start, authenticated
whole-target capture, release, serving and post-serving readback while the
preflight stayed non-mutating.

## Boundaries

This is same-host loopback product-process evidence. It does not qualify
cross-host operation, physical power loss, a production supervisor drain, the
default-engine switch, disaster recovery, or 24-hour retention. It is an
operator-safety boundary for the existing weighted-default migration lane, not
completion of the HashiCorp production cutover.
