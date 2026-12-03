# Metadata replica Gateway fixture listener ownership — 2026-12-04

The Gateway follower regression now reserves its replica endpoint through the existing retained-listener fixture before creating the Gateway or starting the actual replica. This fixes a test startup race; production code and every original registration, identity, routing, authentication and shutdown assertion remain unchanged.

During initialization-capture QA on parent `0986cb87` plus the pending feature, affected tests passed, then race failed in `TestMetadataReplicaServerGatewayFollowerFixedRoute/explicit-gateway`: registration timed out and service cleanup reported `listen tcp 127.0.0.1:45363: bind: address already in use`. There was no data-race report. The log proves the bind failure but does not identify the occupant. `backupFreeAddress` releases its socket before `httptest.NewUnstartedServer` and asynchronous replica startup; a health response from an unrelated occupant cannot establish this replica's readiness. The original log and input manifest are retained in the linked JSON.

Only [the affected test](../cmd/server/meta_eventual_replica_test.go) changes: it uses [the existing retained-listener owner](../cmd/server/meta_eventual_listener_test.go) and the existing optional listener factory. The parent never accepts or acknowledges; actual `Run` exclusively owns its duplicate, and LIFO cleanup joins the service before closing the parent. Original nil-factory occupied-port refusal and comprehensive restart/ownership tests remain present. No new production API or test is added.

The 21 pending feature sources/tests were archived byte-for-byte and temporarily restored to parent before these checks. Thus this independent repair is qualified on 1,639 Go/module inputs, with no initialization-capture implementation mixed into its commit. All checks used the short owned disk2 TMPDIR `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`; no `/data1` operation or benchmark was performed.

| Check | Actual command | Wall seconds | Exit |
| --- | --- | ---: | ---: |
| affected | `CGO_ENABLED=0 GOWORK=off go test -count=1 ./cmd/server` | 36.251494 | 0 |
| race | `CGO_ENABLED=1 GOWORK=off go test -race -count=1 ./cmd/server` | 51.525928 | 0 |
| repository | `CGO_ENABLED=0 GOWORK=off go test ./...` | 34.948748 | 0 |
| vet | `CGO_ENABLED=0 GOWORK=off go vet ./...` | 0.957522 | 0 |
| build | `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | 1.408181 | 0 |

[Machine-readable evidence](metadata-replica-gateway-listener-20261204.json) retains exact source/log/build hashes and original failure. Test PASS establishes same-host fixture behavior only; throughput, cross-host/power-loss and production rollout acceptance remain open. Next restore the unchanged pending initialization-capture sources and requalify them against this committed fixture repair.
