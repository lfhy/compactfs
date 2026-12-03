# Native migration accepts actual Authority journal head hashes

The native migration planner rejected a real nonempty weighted Authority source: `entryHash` uses XXH3-128 and returns 32 lowercase hexadecimal characters, while `validateNativeCut` required 64. Authority migration manifests already accept 32 or 64. The previous integration attempt stopped here before target activation, so it did not reproduce the separately suspected post-activation inventory conflict.

`cmd/cluster/native_migration.go` now accepts either existing HeadHash width. SHA256 Authority/file digests still require 64 lowercase hexadecimal characters, an empty cut still requires an empty head, watermarks still must be stable, and native/Authority manifests still compare the complete source cut exactly. It does not pad, rewrite or rehash stored heads. Volume, native manifest, WAL, snapshot and wire formats, Sync/quorum/confirmation boundaries and distributed interfaces are unchanged.

`TestPlanNativeMigrationFromRealNonEmptyWeightedAuthority` commits sequence 1 through a real weighted singleton. A test-owned native callback writes, Syncs and closes its file before returning its watermark. After closing Authority, the test calls the public Authority/native planners and native executor, reads back the complete destination file and reopened manifest, and rejects a different well-shaped 32-character head. This is library planner/executor composition; the native callback is not the product Meta store or a full operator rollout. Cleanup retains the Authority's existing idempotent Close contract.

On base `4f0eadc8`, the original test actually fails (exit 1, package 0.218s) with head `735091d1438c69e4aed67d72765cf3a7`. Fixed focused normal/race exit 0 (package 0.226s/1.243s). The compatibility table preserves valid legacy 64-character and empty-cut cases, and rejects missing, uppercase, nonhex and 31/33/63/65-character heads, heads on empty cuts and malformed SHA256 digests. Existing tests remain unchanged.

Independent main-tree gates, all with `GOWORK=off` and test TMPDIR on isolated disk2:

| Command | CGO_ENABLED | Exit | Wall seconds |
| --- | --- | --- | --- |
| `go test ./cmd/cluster` | 0 | 0 | 21.035 |
| `go test -race ./cmd/cluster` | 1 | 0 | 183.117 |
| `go test ./...` | 0 | 0 | 40.780 |
| `go vet ./...` | 0 | 0 | 1.099 |
| `go build -trimpath -o bin/compactfs .` | 0 | 0 | 2.350 |

All 1,581 Go/module input files and recorded gate-log hashes were rechecked after execution. `gofmt`, all 14 added local documentation links and `git diff --check` also pass before the independent commit. Existing build/dependency caches were reused without changing global Go configuration. Data/TMPDIR stays on disk2; `/data1` and user services are untouched.

Raw original/fixed logs, frozen files and main gate results are under `/srv/compactfs-xfs/disk2/cpfs-native-cut-headhash-20261203-apWdLBFh`; the sanitized [JSON](native-migration-headhash-20261203.json) records source, ELF and log bindings. The original earlier rollout attempt is retained in `/srv/compactfs-xfs/disk2/cpfs-rollout-activation-cut-20261203-tjtXajuH/attempt-v1-native-cut`.

This closes the local HeadHash compatibility blocker. Full external per-service rollout/conversion, the untested activation/inventory interaction, cross-host and physical power-loss qualification remain open. This correctness fix has no throughput measurement.
