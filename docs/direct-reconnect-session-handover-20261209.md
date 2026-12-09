# Direct client reconnect session handover — 2026-12-09

Commit: `d28dcf15 fix(files): close previous session during reconnect`

## Problem

A direct writer that lost only its control transport reconnected with a new
session, but the server-side session from the old connection remained alive
until `SessionTTL` (2 minutes by default). Its handles and unpublished direct
plans still occupied the file's write lease. A write on the reconnected client
therefore kept receiving the client's internal busy status and could not commit
the same file until the old session expired. The old handle was correctly
fenced with `ESTALE`, but the client could not make forward progress on the
same inode.

## Fix

`Client.reconnect` now captures the previous session ID from the recertified
connection's baseline and, after validating the volume identity/capabilities
and before publishing the new generation, sends an idempotent `session.close`
for the old session over the new authenticated RPC connection. The close is
bounded to 5 seconds. A lost close reply is non-fatal: the server's existing
`SessionTTL` reaper remains the fallback, exactly as for a crashed writer.

The close releases the old session's handles, unpublished direct plans and
anonymous transfer plans, while committed namespace mappings and Data objects
are untouched. The new generation remains the only generation accepted by the
client; the old `*File` keeps its original generation and cannot silently
adopt the new one.

## Regression

`TestDirectReconnectRejectsStaleHandleAndOrphanPublish` in
`fs/cluster/files/direct_reconnect_estale_test.go` uses a real authenticated
Files/RF3 direct fixture:

1. generation 1 creates and commits a 64 KiB baseline;
2. the same handle runs `direct.begin` and uploads an orphan object to all
   three Data members;
3. the control RPC is closed and a query forces reconnection to generation 2;
4. the old session and its plan are gone from the server tables;
5. old handle `WriteAt` and `direct.publish_commit` both return `ESTALE`;
6. the committed baseline reads back byte-identical from a peer, and the
   orphan hash is absent from placement (`backend.ErrNotFound`);
7. a fresh handle writes 64 KiB, `Sync(backend=true)` succeeds and the peer
   reads back the new bytes; the orphan bytes are not visible;
8. the old publish remains `ESTALE` after the fresh commit.

## Verification

- focused `-count=3`: PASS 0.245s
- focused race (`CGO_ENABLED=1`): PASS 1.243s
- full `fs/cluster/files` package: PASS 135.101s
- `CGO_ENABLED=0 GOWORK=off go test ./...`: PASS
- `CGO_ENABLED=0 GOWORK=off go vet ./...`: PASS
- `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`: PASS

## Boundaries

This is a same-host loopback fixture. It proves the client-side session
handover and the existing generation/ESTALE fence; it is not a cross-host,
physical power-loss, 24-hour retention or formal-performance qualification.
The server-side authoritative direct/session conditions remain covered by the
separate real-process leader-change and pending-publish tests.

