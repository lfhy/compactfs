# Auth native snapshot final listener release — 2026-12-04

Parent `adac6195beb55ce10a4018e2dffa70ddf92e8f19` plus only eight test lines. Final runtime InstallSnapshot assertions prove native3→5→6, exact complete cuts, original revocation and matching digests before shutdown. The fixture now releases the three parent listener copies immediately after those assertions, before the original serial helper stop/join. Children retain their own descriptor copies until they close. Earlier cold restarts, held-inbound recovery and negative controls still retain their listeners.

The original integrated-feature race check **FAILED** at `native_snapshot_process_linux_test.go:709`, `Auth snapshot helper failed to join`, after runtime recovery had succeeded. Its exact 1,663-input manifest, logs and executed ELFs remain under `/srv/compactfs-xfs/disk2/cpfs-init-effects-root-20261204-tdt0atun/main-qa`. The retained child log reports 5-second TLS timeouts to already-stopped peers while parent socket copies still listen. `Node.Shutdown` waits for upstream Raft shutdown before transport close. This supports the unserved backlog path; no failure-time stack was captured, so it is not a claim of a unique diagnosed blocking stack.

The independent repair preserves the 8-second deadline, forced-kill-and-fail fallback and every business/recovery assertion. No timeout increase, test removal or production change. The 34 pending feature files were byte-checked against their immutable archive and restored to clean parent source before this qualification; they are excluded and need their own final checks after restoration.

| Check | Exit | Wall seconds |
| --- | --- | --- |
| affected | 0 | 16.481 |
| race | 0 | 40.711 |
| repository | 0 | 35.507 |
| vet | 0 | 0.713 |
| build | 0 | 1.363 |

All 1,650 Go/module input paths, sizes and SHA256 stay identical before/after every command. Normal uses `CGO_ENABLED=0 GOWORK=off`; race uses `CGO_ENABLED=1 GOWORK=off`; data and short `TMPDIR` stay on owned disk2. Affected normal/race explicitly use `-count=1`; opt-in actual first-start products are not enabled in this isolated repair. The original native multi-process test runs by default. Full repository testing may reuse valid cache entries. The pure build uses `-trimpath -o bin/compactfs .`; its exact immutable ELF and module metadata are retained. Its VCS identity is parent+dirty, not a clean committed binary.

See the [machine-readable record](auth-native-final-listener-release-20261204.json) for commands, frozen source, logs, exact binaries and review hashes. This only repairs final successful-path fixture ownership. Earlier failed-assertion cleanup is unchanged. Same-host helper tests do not certify cross-host or physical power loss, and wall times are not throughput results. Whole-member HashiCorp transition/release intent/fenced rollback, current formal performance gap and other acceptance work remain OPEN. No `/data1`, user service or engine2 edits.
