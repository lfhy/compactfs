# Adaptive publish-close K=8 crash prefix — 2026-12-11

## Scope

This record closes one scoped gap left by the adaptive (`PublishCloseCoalesceAuto`) A/B at
`b2e5b1f6`: the K=8 cold-reopen matrix previously covered only an explicitly configured
five-millisecond window. It does not claim physical power loss, torn writes, cross-host
replication, a 24-hour gate, FUSE/cross-Client traffic, or formal performance.

## Change

`fs/cluster/files/whole_file_native_crash_linux_test.go` now parameterizes the coalescing
lane as `explicit` or `auto` and adds
`TestScalarPublishCloseAutoNativeSIGKILLReopens`.

For auto mode the test uses two package-private seams:

- `ServerConfig.publishCloseAdmitted` runs after the call has been transferred into the
  coalescer queue.
- `ServerConfig.publishCloseWorkerStart` delays only the local worker until all eight
  admitted callers own queue slots.

Both are nil in production. They do not bypass request authentication, per-file
session/handle/lease, fence/epoch/CAS validation, RF3 receipts, native Sync, the
post-commit proof, or `durable_closed`. Auto mode still has no timer for a lone caller;
the test holds the worker so the real overlap path, rather than eight sequential scalar
lanes, is exercised. After the eighth admission the unchanged queue/window scheduler
forms one K=8 group.

Each case prepares eight independently authenticated clients/files, requires one real
server group (`maxGroup=8`, `batches=1`), and SIGKILLs the owned child at:

- `before-native`
- `after-native-sync`
- `after-proof-confirm`
- `after-durable-closed`

Both the non-fused and fused native tails are run. The parent then cold-reopens the same
roots with fresh memory and verifies Authority/Raft/native cuts, all eight RF3 payloads,
mappings, watermarks, lease cleanup, and a new write/readback.

## Evidence

On the development host:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files \
  -run '^TestScalarPublishCloseAutoNativeSIGKILLReopens$' -count=1 -timeout=5m
ok  github.com/lfhy/compactfs/fs/cluster/files  10.323s
```

```text
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files \
  -run '^TestScalarPublishCloseAutoNativeSIGKILLReopens$' -count=1 -timeout=8m
ok  github.com/lfhy/compactfs/fs/cluster/files  15.742s
```

The existing explicit-window K=8 matrix and the adaptive-coalescer unit test were rerun
together:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files \
  -run '^(TestScalarPublishCloseCoalescedNativeSIGKILLReopens|TestPublishCloseCoalesceAutoCreatesAdaptiveCoalescer)$' \
  -count=1 -timeout=6m
ok  github.com/lfhy/compactfs/fs/cluster/files  10.953s
```

Observed witnesses (normal run):

| fused | stage | group | batches |
|---|---|---|---|
| false | before-native | 8 | 1 |
| false | after-native-sync | 8 | 1 |
| false | after-proof-confirm | 8 | 1 |
| false | after-durable-closed | 8 | 1 |
| true | before-native | 8 | 1 |
| true | after-native-sync | 8 | 1 |
| true | after-proof-confirm | 8 | 1 |
| true | after-durable-closed | 8 | 1 |

## Boundaries

- Same-host owned child `SIGKILL`, not physical power loss.
- The product default remains `PublishCloseCoalesceAuto=false` and explicit window `0`.
- Cross-Client/FUSE, cross-host, torn write, 24-hour retention, and formal performance
  remain OPEN.

