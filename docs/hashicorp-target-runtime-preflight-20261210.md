# HashiCorp target runtime identity gate

Date: 2026-12-10
Base: `286b1ffe` plus the work in this change

## Scope

This change closes one fail-closed operator gap before a HashiCorp migration
can stop or fence an old service. When an operator supplies the product
cluster-config map for the target, the rollout now assembles every effective
target member's real Authority identity and requires it to match the target
manifest, live membership plan, Authority destination root and mTLS transport
before any external lifecycle command or started-rollback Authority side
effect.

It does not switch the production default away from weighted Raft and does not
claim cross-host, physical power-loss, 24-hour, Kubernetes/operator,
HSM/remote-audit or formal-performance qualification.

## Operator surface

`server migration-rollout` adds:

- `--hashicorp-target-runtime-configs` /
  `hashicorp_target_runtime_configs`: a canonical JSON map from member ID to
  the product cluster-config file that member will open;
- `--hashicorp-target-runtime-configs-required` /
  `hashicorp_target_runtime_configs_required`: make omission of the map a hard
  failure instead of the historical compatibility path.

The map reader rejects symlinks, non-regular or oversized files, trailing
JSON, an empty map and non-canonical bytes. Every configured path is also
checked against the rollout's managed/evidence paths and against the other
runtime configs.

## Exact checks

For every effective member, the gate verifies:

- exactly one runtime config and one Authority destination exist, with no
  missing or extra member;
- the config's role matches the scoped Authority service;
- `ReplicaID`, cluster ID, group ID, generation and epoch match the target;
- the runtime explicitly selects `hashicorp-raft` and has a live HashiCorp
  config;
- the configured membership-plan path is the rollout's byte-exact live plan;
- the destination `hashicorp-target.json` still matches the immutable or
  plan-derived target;
- `AuthorityConfigChecked` produces a HashiCorp (not weighted) runtime with
  the exact NodeID and target identity;
- the assembled mutual-TLS transport validates the local member and the
  effective peer/certificate-pin set.

When a live membership plan is present, its effective members are the required
set. This includes voters added after migration and avoids treating the
immutable three-member target as the current four/six-member runtime set.
Plan-added members reuse their post-AddVoter destination manifest; the
original members may retain the immutable v1 target while the effective
started-rollback target is the v2 plan-derived target. That compatibility
accepts only an effective target whose `SourceTargetDigest` is the immutable
target digest.

The check is read-only. It loads configs, derives Authority identity and
validates TLS material without opening the engine or publishing a marker.

## Durable rollout state

The rollout operator document gains version 12 with:

- `hashicorp_target_runtime_config_sha256`, the SHA-256 of the canonical
  member-to-path map;
- `hashicorp_target_runtime_configs_required`, the explicit omission policy.

Versions 1 through 11 remain readable, and an old state is not rewritten just
by reading or preflighting it. A later state write upgrades to v12 only when
the runtime-config policy is present. The binding is checked on every resumed
step, and changing the path map or weakening the required policy fails closed.

Version 12 is a migration-rollout operator-state version, not a volume, Raft
wire, snapshot or FSM format change. It supports both a transition-bearing
first-start state and an independent runtime-identity binding. A v12 document
that carries only the runtime binding must not claim a first-start transition;
legacy v7-style serving-hold/history fields may be present only as a complete
pair and only with their existing complete conversion evidence.

## Started-rollback placement

`PrepareStartedRollbackArtifactsFromAuthorityOptions` validates the exact
product runtime set after loading the plan-widened effective target and before
Authority `Status`, fence installation or `Begin`. A missing or drifting
runtime therefore cannot stop a target, install a fence, publish an operation
or call the Authority endpoint.

## Verification

Focused tests cover exact Meta/Auth product identities, plan and non-plan
member sets, missing/extra config or destination members, role, replica,
cluster, engine, pin, membership-plan and destination drift, symlinked configs,
the durable v12 map/required binding, v11 read and next-write upgrade, and v12
runtime binding without an initialization transition. A pre-Authority negative
also proves that missing configs do not publish an operation artifact or reach
the endpoint.

Current gates:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server
cmd/cluster  52.976s PASS
cmd/server   52.635s PASS

CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster ./cmd/server \
  -run 'HashiCorpTargetRuntime|StartedRollbackRejectsTargetRuntime|MigrationRolloutCLIParsesRequiredTargetRuntimeConfigs'
cmd/cluster  6.380s PASS
cmd/server   1.115s PASS
```

The real product ELF used for the retained lifecycle runs had SHA-256
`eba68d9b1e59867df8b417abea139b2275a1b42f74c0739ac091a1380362bcd0`
and was built with:

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o <root>/compactfs-fixed .
```

Real same-host product-process results:

- four members: PASS 10.89s, root
  `/srv/compactfs-xfs/disk2/startedrb-runtime-v12-final.LO5ud4/run4b/meta-first-start-serving-1555414875`;
  leader `meta-4` term 4, four target stops/proof, two coordinator SIGKILL
  windows, four control copies, control-only term 5, quarantine, End
  `closed`, post-closed term 6 cut 51 readback/new write, and the weighted
  source remained byte-identical and fenced at cut 6;
- six members: PASS 17.28s, root
  `/srv/compactfs-xfs/disk2/startedrb-runtime-v12-final.LO5ud4/run6/meta-first-start-serving-1551056903`;
  three AddVoter operations, six-process cold restart, six target
  stops/proofs/control copies, control-only term 5, End `closed`, and
  post-closed term 6 cut 51 readback/new write.

The same four-member lane also passed `-count=2` in 21.873s and the six-member
lane passed `-count=2` in 33.879s under the `run4-count2` and `run6-count2`
isolation roots.

Retained failure:

- `/srv/compactfs-xfs/disk2/startedrb-runtime-v12-final.LO5ud4/run4` failed
  in started-rollback prepare. The first v12 validator treated every v12
  document without a transition object as one with no serving hold/history,
  but the real migrated fixture correctly carried the complete legacy v7
  policy pair. The validator now accepts either a complete legacy pair or
  neither, while transition-bearing v12 remains strict. The failure is not
  counted as a pass.

## Remaining work

- A real production-default switch and operator/Kubernetes supervisor are
  still absent; weighted remains the default.
- Cross-physical-host networking, power loss, 24-hour retention, HSM/KMS,
  remote audit and formal performance are OPEN.
- The engine open/snapshot/membership conversion and offline migration
  executor must still be composed and rehearsed as one production lifecycle.
