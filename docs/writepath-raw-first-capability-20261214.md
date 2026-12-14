# Raw-first direct capability

`VolumeInfo.RawFirst` is an optional session capability backed by
`ServerConfig.Compactor`. A server advertises it only when a bounded,
independently owned compactor is present on a fixed-chunk placement service.
Reconnect compares the bit with the original volume handshake and fails closed
if it changes; an old peer that omits the JSON field remains `false`.

With the capability, the direct client does not synchronously invoke its gzip
or remote compute encoder before the foreground upload. It uploads the raw
window, waits for the existing RF3 receipts and durable namespace mapping, and
then enqueues the exact raw reference as a best-effort compaction hint. The
worker later encodes and CAS-replaces placement followed by a namespace
expected-reference CAS. A full queue therefore cannot move the write's
confirmation boundary.

The capability is still opt-in: `cmd/server` has not yet constructed workers
for production namespaces in this step. Tests cover a real Files/RF3 fixture
with a recording worker and verify that the foreground canonical placement and
namespace ref are raw before the hint is delivered.
