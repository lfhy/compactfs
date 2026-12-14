# Fixed/raw aligned begin+prepare fast path (2026-12-14)

## Scope

The write-path profiles showed that a complete fixed/raw window paid a separate
`direct.begin` and `direct.prepare` control round trip after the first window.
This change extends the existing optional `direct.begin_prepare` operation to
complete, chunk-aligned windows at non-zero offsets. A partial or unaligned
write still uses the old path so its preimage can be read and preserved.

The wire capability is additive: `VolumeInfo.begin_prepare_full_window` is
optional and defaults false when an older peer omits it. The client uses the
new path for a non-zero window only when that capability is present, so an old
server that advertises the original `begin_prepare` capability remains
compatible. The server validates the offset before admission and rechecks the
captured authoritative entry before acquiring a durable writer lease.

## Correctness boundary

The fused request still performs the same durable writer-lease Acquire, fresh
entry snapshot, RF3 object preparation and receipt signing. `publish_commit`
still performs placement publication plus the dependent namespace CAS/Sync;
the RF3 and metadata confirmation boundary is unchanged. The complete-window
restriction is what avoids treating a partial body as a complete replacement;
non-zero partial writes and old peers are covered by fallback tests.

Focused normal and race tests pass:

```text
TestDirectBeginPrepareFullRawWindowsAndFallback
TestDirectBeginPrepareFusesAlignedSubsequentChunk
TestDirectBeginPrepareOldPeerKeepsAlignedWindowFallback
TestDirectBeginPrepareMalformedResultDoesNotUploadOrReplay
TestDirectPublishCommitRawMissAndExistingPeerCompatibility
```

These are same-host authenticated Files/RF3 fixture tests. They prove the
control-call reduction and readback/compatibility boundaries, not a formal
throughput result or cross-host/power-loss qualification. A bounded performance
screen will be recorded only after the remaining write-path code changes settle.

## Bounded disk2 screen

After the implementation and full checks, one isolated 20x-per-arm run used
three Local Data replicas on `/srv/compactfs-xfs/disk2` with 64 KiB windows:

```text
sync-gzip:      3,177,678 ns/op, 20.62 MB/s, confirm 3,177,668 ns/op
raw-first-gzip: 3,122,081 ns/op, 20.99 MB/s, confirm 3,122,070 ns/op
```

The raw-first arm also reported `7,081,445 drain-ns/op`; the run is a single
same-host diagnostic and the worker drain is outside foreground confirmation.
It is not a randomized/repeated A/B, cross-host, power-loss or formal
performance qualification, and it does not establish the 100 MB/s target.
