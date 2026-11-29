# Withdrawn direct durable Sync/Fsync elision (2026-11-29)

The commits `90f76935`, `106587da`, and `95bc23a9` briefly added a client-side
`directDurable` proof that skipped the next `File.Sync`/`Fsync` RPC after a
successful direct commit. They are withdrawn from the active implementation.

The proof was stored on one remote client handle, while the server shares one
`core.Handle` by inode across sessions. A different writer can perform
`SetAttr`, `Truncate`, `Discard`, or a buffered write and advance the shared
`dirtyGeneration`. The first client's local proof has no linearizable way to
observe that change. Metadata change polling cannot repair this: delivery is
asynchronous and has a race with `Sync`.

`TestDirectWriteDoesNotHideOtherHandleMutationSync` binds the required negative
case to the authenticated control path: one client performs a direct write, a
second session mutates the same inode, and the first client's `Sync(true)`
must still issue `file.sync`. The test does not claim a performance result.

A future optimization needs a server-side generation check or a
linearizable probe that preserves the shared-handle durability boundary. The
current implementation keeps the `file.sync`/`file.fsync` RPCs and all
quorum, RF3, Lease/Fencing, native Sync, and volume-format behavior.
