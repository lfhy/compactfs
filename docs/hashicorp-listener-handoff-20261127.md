# HashiCorp process listener handoff (2026-11-27)

This change fixes a test startup race found by the RPC optimization race gate. The original log is retained under the private disk4 evidence root. `reserveAuthorityHCAddr` listened on `127.0.0.1:0`, immediately closed the socket, and later started a child that bound the selected address again. The original failure was `bind: address already in use`; the competing socket owner was not recorded, so the report does not uniquely attribute that event to a particular process.

`SecureTransport.Listen` is an optional local listener factory, explicitly excluded from JSON with `json:"-"`. Nil uses `net.Listen`; the returned listener is still wrapped by the original TLS, certificate pins, static-member and cluster/group/generation/epoch checks. A successful factory transfers ownership to the transport. Error results and invalid authenticated configuration close the returned listener; `(nil,nil)` is rejected. This is an in-process adapter API, with no CLI/TOML, RPC, persisted identity, WAL or volume-format change. FUSE, Afero and NBD need no new storage option. Quorum, native Sync and RF3 confirmation remain unchanged.

The Linux Authority process fixture retains each parent TCP listener and passes a duplicate through `exec.Cmd.ExtraFiles`. Each child consumes FD 3 once, closes its raw FD wrapper after `net.FileListener`, and gives the duplicate listener to the authenticated transport. Every startup closes its parent temporary duplicate, including failures. The original parent listener remains owned by test cleanup across SIGKILL and restart; child cleanup runs first. Both source and materialized target rehearsal share this path. Inherited host listeners are refused for network-namespace helpers.

While a child is stopped, the retained parent socket can queue connections in the kernel backlog. The parent never accepts, authenticates or acknowledges Raft requests. These tests therefore verify process recovery and port ownership, not disappearance of the TCP endpoint when a process dies. Existing real namespace/partition product tests keep their ordinary listener path.

The new real-process regression starts and SIGKILLs the helper twice, commits sequence 1, restarts, then commits sequence 2, rejects competing binds before/during/between both lifetimes, then closes all owners and binds the endpoint again. A negative control restores the original unconditional `net.Listen` call while keeping the fixture and factory field, so compilation succeeds and the held port deterministically rejects startup. A second negative control removes the JSON exclusion and verifies the non-nil runtime callback makes serialization fail; restoring it preserves the pre-existing transport JSON fields. Existing three-process failover/snapshot and opt-in target materialize/restart/failover/rollback tests are retained.

The final frozen source passed all required gates. The earlier v1 gate results also passed and are retained; final v2 adds only the JSON exclusion and serialization regression. All 1,370 recursive Go/module inputs (718 production) stayed byte-identical within each final positive gate. `go test ./...` reported 54 passing packages, including 42 cached results.

| Final check | Exit | Wall seconds |
| --- | ---: | ---: |
| focused | 0 | 4.241 |
| affected | 0 | 43.057 |
| full | 0 | 49.066 |
| race8 | 0 | 62.152 |
| rehearsal-normal | 0 | 1.639 |
| rehearsal-race | 0 | 3.231 |
| vet | 0 | 1.160 |
| build | 0 | 3.186 |

Both final negative controls exited 1 from the intended behavior, not compilation: original unconditional listen (2.114s) and unexcluded runtime function serialization (0.634s). Restored focused checks ran eight targets. The opt-in rehearsal printed PASS rather than SKIP in both normal and race runs; its owned directories were empty afterward. No Authority helper processes remained, and the new regression successfully rebound its endpoint after all socket owners closed.

Commands used `CGO_ENABLED=0 GOWORK=off`, with `CGO_ENABLED=1` only for race and a short isolated disk4 `TMPDIR`. Affected tests were `go test ./utils/hashicorpraft ./fs/cluster/authority -count=1`; full tests, `go vet ./...`, and `go build -trimpath -o bin/compactfs .` ran from the repository root. Race additionally covered cluster/auth/files/placement/writerlease/cmd/server. The target-state rehearsal used the existing opt-in test with an isolated disk4 root.

The [machine-readable results](hashicorp-listener-handoff-20261127.json) bind the actual commands/log hashes, changed source and retained ELF SHA-256 `eb81c3c4f662fd1316c4a15f06536115aafe22bb422620b2a3fd07bbe41ac9a2`. The private evidence index contains 74 artifacts, all rehashed, SHA-256 `53bad4ae7c4d0486bdad72c41d299c47ef4bf39562016595c145e1dc572bda64`. Raw logs and test identity files remain under the isolated evidence roots.

 All data and temporary files are in isolated disk4 directories; no `/data1` access, user service stops, benchmark writes or performance claims are part of this fix. RPC source is preserved separately and its A/B has zero builds and zero timed cases at this pause. Cross-host, physical power loss, production rollout and the write-performance gap remain open.
