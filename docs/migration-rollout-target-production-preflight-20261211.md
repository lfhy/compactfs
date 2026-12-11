# Migration rollout target production-address preflight

Date: 2026-12-11

Base: clean `94570a3f` (`fix(cluster): reject unusable rollout target TLS material`).

## Scope

`server migration-rollout` already assembled every effective HashiCorp target
member's product config and validated its local mTLS material before Stop,
Fence, Start or a started-rollback action. The target configs were not required
to pass the target product's opt-in non-loopback production-address gate.

This step adds a default-off rollout flag:

```text
--hashicorp-target-production-preflight
[cluster.migration_rollout]
hashicorp_target_production_preflight = true
```

When enabled, every effective target runtime config must pass the same
`validateHashicorpProductionConsensus` gate used by the target process. The
gate runs while the old source is still untouched and rejects loopback,
unspecified, link-local/multicast, zone-scoped, malformed or non-concrete Meta
service, consensus endpoint, bind/advertise, static bootstrap and effective
plan voter addresses. DNS names remain symbolic and are not resolved.

The flag requires both an exact target runtime-config map and
`--hashicorp-target-runtime-configs-required`. Omitting either is rejected at
command initialization and again during rollout validation.

## Durable policy

The production flag is persisted in rollout state so a later `step`,
`started-rollback-*` or `preflight` invocation cannot silently remove it after
the source has been stopped or fenced.

New states with this policy use format version 13. Version 13 is the existing
v12 runtime-config binding plus:

```json
"hashicorp_target_production_preflight": true
```

Version 12 and all older states remain readable. A v12 state cannot carry the
new policy; enabling it mid-rollout is rejected rather than upgraded in place.
Any change to the production flag, required-config policy or config-path map
fails closed.

This is rollout coordinator metadata, not an on-disk storage or wire-format
change. The cluster configuration, Authority/Raft data, volume formats, Sync
boundaries, RF3 payloads, leases, fencing and CAS are unchanged.

## Verification

Focused tests cover:

- the existing static and live-plan target identities still accept the
  same-host fixture when the new flag is absent;
- enabling the production flag rejects the fixture's loopback target config;
- the new policy is durably bound with state format version 13;
- removing the policy from a bound state is rejected;
- v12 states without the flag remain valid, while a v12 state carrying the
  flag is rejected;
- CLI and TOML parsing, including rejection of the flag without the required
  target-config map.

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server \
  -run '^(TestHashiCorpTargetRuntimePreflightAcceptsExactProductIdentities|TestHashiCorpTargetRuntimeProductionPreflightRejectsLoopback|TestHashiCorpTargetRuntimeConfigBindingIsDurable|TestHashiCorpTargetRuntimeV12DoesNotImplyInitializationTransition|TestMigrationRolloutCLIParsesRequiredTargetRuntimeConfigs|TestMigrationRolloutCLIReadsTOML)$' \
  -count=1 -v
ok github.com/lfhy/compactfs/cmd/cluster 0.053s
ok github.com/lfhy/compactfs/cmd/server 0.016s
```

Full affected packages:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server -count=1
ok github.com/lfhy/compactfs/cmd/cluster 48.444s
ok github.com/lfhy/compactfs/cmd/server 55.966s
```

Complete repository gates:

```text
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

## Boundaries

This remains a static configuration gate. It does not resolve DNS, contact a
target, prove separate physical hosts, validate firewall reachability, inspect
remote peer chains, provide HSM/KMS custody, prove quorum placement, or replace
an external supervisor. Cross-host cutover, physical power loss,
Kubernetes/operator orchestration, remote audit, 24-hour operation and formal
performance remain OPEN. The production default engine remains weighted.
