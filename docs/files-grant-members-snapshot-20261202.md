# Request-local grant membership snapshot (2026-12-02)

`Server.grants` previously called `Store.Members()` inside the replica loop.
For RF3 this copied and sorted the full registry three times per object;
K=8 whole-file preparation reached this edge 24 times. The function now obtains
one member list for the call and still matches every replica's exact NodeID,
StorageIncarnation and Healthy state. This reduces this edge to eight registry
snapshots per K=8 preparation. It is a deterministic reduction in local work;
no wall-time or throughput gain has been isolated.

The snapshot is a local variable, released when the call returns. Nothing is
cached between requests. A later request sees removal, unhealthy state,
replacement incarnation and endpoint updates. RF3 write issuance still rejects
missing replicas before issuing any credential; reads retain healthy survivors.
The original issuer and exact namespace/volume/plan/object/upload/attempt/expiry
scope remain. Data admission, receipts, final placement/Lease/Fencing/CAS,
Authority/native Sync and durable-close boundaries are unchanged. This is not
a distributed membership barrier and creates no interface, format or protocol.

Tests use a mutable member source with the real core/placement/HMAC fixture.
They cover a single consistent read, refreshed next requests, removed/unknown/
unhealthy/replaced nodes, updated endpoints, read survivors, exact credential
claims and issuer errors. The old production source with the same tests fails
in a retained disk4 overlay negative control. Normal and race focused runs
(repeated 10 times) pass; the main-tree complete Files tests pass in 82.300s
and Files race in 122.659s. Full repository `CGO_ENABLED=0 GOWORK=off go test ./...`,
`go vet ./...` and `go build -trimpath -o bin/compactfs .` all exit 0. All storage temporary data is isolated on disk2/disk4.

The next diagnostic remains the already declared three fresh clusters with
1,000 files per scalar/K8 branch, 64 KiB raw, c=1, backend durable close and
complete post-write readback; measured order is scalar-first, batch-first,
scalar-first. Product and client inherit explicit `GOMAXPROCS=2`, `GOGC=200`,
`CGO_ENABLED=0`, `GOWORK=off`. These runtime settings are declared before any
round and are the same for both branches and all rounds. They do not make this
workload equivalent to the historical 4 KiB local single-writer baseline.
No cross-host, power-loss, formal old/current or proof-only speedup claim.
