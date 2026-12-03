# One Authority service per rollout — 2026-12-03

The generated production Meta and Auth configurations have independent member IDs, Raft groups, native domains and journal cuts. The previous coordinator required both real service fences to match one `MigrationBundle.Authority.Source`. A genuine Meta fence and a genuine Auth fence therefore could not satisfy that single-cut contract. Replacing either response's Source or weakening the comparison to ClusterID would discard the identity that the fence is meant to prove.

A disk2 regression first produced evidence through the actual Meta/Files and Auth/native migration adapters. They shared cluster, incarnation and epoch, while Meta had its own node/group and namespace sequence 4 and Auth had its own node/group and auth sequence 1. The Auth adapter rejected the Meta cut, accepted its own cut and renewed that canonical fence. Each original response passed its own concrete proof validation; the old two-service validator rejected the other response for either choice of bundle cut. Original normal/race failures and unchanged evidence bytes are retained in `/srv/compactfs-xfs/disk2/scope-regression-20261203-7aa42353`.

The repair is an explicit `MigrationRolloutConfig.AuthorityService` and CLI/TOML `--authority-service` / `[cluster.migration_rollout].authority_service`. Values are exactly `meta` or `auth`. Each such coordinator owns one Authority/native bundle, one selected service fence and the native drain evidence for that bundle. The selected service keeps its complete original source-cut, kind, durable fence, quiesce/native watermark and fresh-consensus requirements. It does not combine two independent groups into one transaction.

Compatibility rules:

| Durable state | Authority service | Target proof | Rollback proof | Required evidence |
| --- | --- | --- | --- | --- |
| v1–v4 | absent | original v2/v3; HashiCorp requires v3 | original v2/v3 with existing inventory constraints | Meta + Auth + native, all three SHA-256 digests |
| v5 | exactly meta/auth | v4 with the same `authority_service` | v4 with the same `authority_service` | selected service + native; unused service path and digest must be empty |

An empty configuration retains the original strict two-service contract. Existing state is not silently assigned a service or rewritten as scoped state. A new scope creates v5 state; changing/removing it on resume fails before external commands. Old readers reject the new state/proof versions. Canonical old JSON remains readable. The original v4 first-start/marker compatibility boundary remains v4. No volume, native database, Authority WAL, fence-envelope v1 or native-drain-envelope v1 format changes.

Proof v4 adds `authority_service` to `MigrationTargetProof` and `MigrationRollbackProof`. The unused digest remains an empty string in the existing evidence object; it is not replaced with a dummy hash or proof. Missing selected/native hashes, an extra unused hash, wrong/missing service, cross-service source cuts and old proof versions in a scoped rollout fail closed. HashiCorp inventory, hold/release, completed activation, conversion receipt and rollback readback checks retain their existing requirements.

External lifecycle commands receive coordinator-owned `CPFS_MIGRATION_AUTHORITY_SERVICE` from durable state; inherited values cannot replace it. For an Auth rollout, supply `--authority-service auth`, only `--auth-quiesce-evidence` plus `--native-drain-evidence`, and use `cpfs server migration-fence fence --service auth` with the original authentication/fence-file arguments. Meta uses the analogous `meta` values. The migration-fence CLI must reject a nonempty scope that differs from `--service` before dialing or sending a fence RPC. Its standalone/legacy default remains Meta. Operator commands still own stop, source fencing, native drain, target start and proof publication. Source preflight still requires a stopped directory.

The opt-in regression is checked into `cmd/server/migration_service_scope_meta_real_test.go`, `cmd/auth/migration_service_scope_auth_real_test.go` and `cmd/cluster/migration_service_scope_real_consumer_test.go`. The tests default to Skip. Run the three stages sequentially on a fresh private 0700, canonical, symlink-free directory. Meta creates an ownership marker; evidence publication refuses to replace an existing file. The consumer checks the original response bytes stay unchanged. Normal reproduction:

```bash
scope_root=$(mktemp -d /srv/compactfs-xfs/disk2/cpfs-scope-normal.XXXXXX)
export COMPACTFS_MIGRATION_SCOPE_EVIDENCE_ROOT="$scope_root"
export TMPDIR="$scope_root"
CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMigrationAuthorityServiceRealMetaEvidence$' -count=1 -v
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth -run '^TestMigrationAuthorityServiceRealAuthEvidence$' -count=1 -v
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run '^TestMigrationAuthorityServiceRealEvidenceConsumer$' -count=1 -v
```

For race, use another fresh root, `CGO_ENABLED=1` and `go test -race` in all three commands. After each sequence, run `unset COMPACTFS_MIGRATION_SCOPE_EVIDENCE_ROOT` before any whole-repository test: rerunning a producer against its existing artifacts must fail no-replace. Use a fresh root for another sequence. Test logs bind each test ELF SHA-256 and the canonical response digests.

The pre-RPC guard test runs a counted live authenticated endpoint. All twelve wrong-scope/route/action combinations observe zero HTTP/WebSocket requests and zero authenticated RPCs; two legacy/Meta status positive controls reach the same endpoint. Public coordinator tests separately cover scoped v4 target/rollback and completed opened-root rollback inventory binding. Their target and native-drain fixtures remain synthetic.

Final main-tree evidence is retained in `/srv/compactfs-xfs/disk2/cpfs-authority-scope-main-20261203-no35a2iv`. All ten adopted Go files match the independently reviewed frozen candidate SHA-256 values; `source-inputs.json` binds all Go/module inputs. Complete affected package tests (`./cmd/cluster ./cmd/server ./cmd/auth`, `-count=1 -p=1`) pass normal in 82.712s and race in 273.049s. The six opt-in main-tree producer/consumer stages pass normal and race, retaining distinct original artifacts and ELF/response hashes. Full `CGO_ENABLED=0 GOWORK=off go test ./...` passes in 106.072s, `go vet ./...` in 1.057s and `go build -trimpath -o bin/compactfs .` in 2.319s. Each command's actual arguments, exit status, elapsed wall time and log SHA are recorded in `main-checks.json` and `main-real-checks.json`. These are validation durations, not performance measurements. Gofmt, changed local links and `git diff --check` pass.

The retained producer/consumer evidence is same-host API composition through real weighted/native stores and production adapters; it is not an authenticated network lifecycle, three-member partition, conversion, cross-directory transaction, cross-host or physical-power-loss qualification. All new test/data roots are below disk2/disk4. No `/data1` content or user service is touched, and there is no new throughput result.
