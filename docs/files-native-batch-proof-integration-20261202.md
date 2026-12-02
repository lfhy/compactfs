# Native placement batch and exact proof integration (2026-12-02)

This step adds a regression for the production native placement range callback
and the whole-file batch post-commit proof together. It changes test assembly,
not the storage, wire or volume formats, and makes no new throughput claim.
The source baseline is `6a73cd2f`; the implementation under test includes
`7fc7eea6`, `4e4bc153` and `001d7dde`.

`TestCreateDataWriteCloseBatchNativeRangeProof` uses three weighted Authority
voters over authenticated TCP/WebSocket RPC, three RF3 Data HTTP endpoints,
real placement bbolt stores and replicated namespace engines. All voters and
Data endpoints run inside one test process on the same host. This is not a
three-product-process, cross-host, physical-power-loss or benchmark result.

The new fixture explicitly registers `Authority.RegisterNativeBatch` with
`placement.Store.ApplyBatch`. Existing scalar fixtures retain their original
registration so the old per-command checks remain meaningful. For K=3 fixed/raw
files, both the real-proof and nil-proof cases assert:

- One final RPC and nine RF3 PUTs; all three returned files are combined and
  durable-closed.
- Three original contiguous placement commands followed by one namespace
  command, preserving their original Authority sequence numbers.
- One final Raft bbolt transaction and one placement bbolt transaction on each
  voter; each native callback successfully applies exactly three commands.
- Every voter has the exact canonical references and full payload readback;
  native placement/namespace watermarks match the Authority domain cuts, with
  no pending work after the normal test's explicit cleanup drain.
- The real proof is consumed once with zero duplicate post-range namespace
  `Sync` calls. The nil-proof result consumes no proof and executes one ordinary
  post-range `Sync`. Native range Apply/Sync remains required in both cases.

The transaction observations read bbolt meta transaction IDs around the final
range. This Files test cannot intercept placement's private `syncIndex`; the
explicit native Sync count is covered by placement's own existing tests. The
normal cleanup drain is deliberately after the proof/Sync assertions and is
not evidence for the SDK-return crash boundary.

Validation from the main tree, with a short isolated TMPDIR under
`/srv/compactfs-xfs/disk2/t.l0YS`:

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

All commands exited zero. The normal Files and repository checks reused the Go
result cache; the whole Files race run completed in 123.445 seconds. `gofmt`,
local documentation links and `git diff --check` are checked before commit.
No workload data was written to `/data1`.

Still open: true SIGKILL/reopen at native-batch and proof-consumption windows,
including SDK-return without an extra cleanup/Sync; native transaction-to-Sync
interruption; scalar/export performance, formal old/current comparison,
production migration rollout, cross-host operation and physical power loss.
The existing [three-round K8 result](wholefile-k8-three-round-8b1de811-20261202.md)
is a separate explicitly batched SDK diagnostic.
