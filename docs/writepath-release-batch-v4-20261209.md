# Writerlease batch release v4 in the fused publish range (2026-12-09)

## Scope

This change removes the per-file writerlease command amplification from the
K-file combined publish range. It does not change K, client wire, RF3, lease
validation, Sync, the acknowledgement boundary or any volume on-disk format.

Before this change a K=8 group with fused releases carried:

```text
create range: namespace x1, writerlease x8
volume accounting: placement x7
final range:  placement x8, namespace x1, writerlease x8
```

The final range therefore had 17 commands and the whole group 33 commands. The
seven volume-accounting placement commands are part of the existing create
path; they are not object publications and were missing from the earlier
theoretical count. A new writerlease v4 event carries a bounded set of exact
records in one command:

```text
final range: placement x8, namespace x1, writerlease x1
```

The measured product group now has 26 commands and 18 Authority transactions.
Both cases still commit the mapping and lease release through the same single
ordered Authority range and still return `durable_closed` only after the normal
native Apply/Sync and successful reply. These are structural counts, not a
throughput claim; no pre-change transaction count is inferred beyond the seven
removed writerlease commands.

## Format and apply rules

`RelocatableReleaseBatchPayload(records)` emits writerlease journal version 4
with `operation=release`, `epoch=0`, one common fence and 2..`MaxReleaseBatch`
exact targets. It rejects mixed fences, duplicate IDs and incomplete records.
The decoder applies the same bounds before staging.

`stageLeaseDelta` validates the complete target set on the current state before
any publication:

- a missing exact token is already satisfied and removes nothing;
- an existing token must match owner, record epoch and the event fence;
- one mismatching token rejects the whole event with zero removal;
- publication removes the validated set and advances only `applied`, never the
  writerlease domain epoch or fence.

Version 3 single-record bytes and the ordinary v1/v2 release paths are
unchanged. A K=1 publish keeps using v3; a multi-file publish uses v4 only when
both `FusedRelease` and `FusedReleaseBatch` are available and the batch callback
returns a payload. Otherwise it falls back to per-lease v3, then to the original
asynchronous cleanup path.

## Capability gate

`compactfs.writerlease.relocatable-release-batch` v1 is advertised separately
from the v3 capability. `Authority.RelocatableReleaseBatchReady` requires a
stable weighted leader and a fresh all-positive-voter capability barrier for
both v3 and v4, cached by term and activation. A majority is insufficient: an
old voter that cannot decode v4 would leave the ordered range Pending. The
product Meta assembly wires the v4 callback only through this gate.

## Evidence

- `fs/cluster/writerlease`: batch encode/apply tests cover epoch preservation,
  all-target removal, missing-token satisfaction, altered owner/epoch/fence
  rejection with zero state change, duplicate/mixed-fence and size bounds.
- `fs/cluster/files`: the real three-voter/three-RF3 Local batch fixture now
  expects K+2 final payloads for K=3 (5 instead of 7), zero active/local leases
  and zero cleanup permits; a forced no-batch-callback case falls back to
  `2*K+1` per-lease v3 payloads.
- `fs/cluster/authority`: the real weighted three-voter fixture hides v4 on one
  follower, requires `RelocatableReleaseBatchReady=false` while v3 remains
  ready, then restores it and requires true.
- `cmd/server`: product assembly compiles and the existing scalar fused-release
  journal-shape test still passes. A new production-assembly K=8 test writes
  eight 16 KiB files, reads every object back, stops all owners and inspects the
  real bbolt journal: the create prefix is `namespace x1 + writerlease x8`, the
  final range tail is `placement x8 + namespace x1 + writerlease v4 x1`, and the
  single v4 event carries all eight exact targets, one common fence and
  `epoch=0`. `-count=3` measured the same 26-command/18-transaction shape each
  time (7.03s / 6.59s / 6.77s).
- `fs/cluster/files`: `TestCreateDataWriteCloseBatchNativeSIGKILLReopens` now
  runs the fused v4 lane at all four crash boundaries. All 12 subtests pass in
  14.94s; the fused witness range is `11..15` (`placement` 13, `namespace` 14,
  `writerlease` 15), and the `after-proof-confirm` / `after-durable-closed`
  children cold-recover with `Last/Applied=15`, namespace `14`, scalar replay,
  zero remaining leases and a successful post-recovery write. This is a
  same-host SIGKILL of a process that owns all three Local Data members, not
  cross-host or physical power-loss evidence.

The fused crash matrix also exposed a proof-identity assumption: the final
ordered range now ends in a `writerlease` command, while the replica engine's
native domain is still `namespace`. `PostCommitProof.RangeDomainSequence`
records the last exact sequence of every domain in the proven range, and the
replica confirms its own namespace sequence by membership instead of requiring
that it own the physical tail. `postCommitRangeMatches` requires every recorded
domain watermark to equal its sequence, so this is not a weaker tail check; a
stale, foreign, revoked or partially applied range still returns `false,nil`
and the caller keeps the original full barrier plus native Sync fallback.

Commands run at this change:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/writerlease ./fs/cluster/files ./fs/cluster/authority ./cmd/server -count=1
```

Result: all four packages pass (writerlease 13.797s, files 128.157s, authority
149.316s, cmd/server 51.078s on this host).

## Remaining open

- No matched 8/32-writer A/B for v4 yet; no throughput claim is made.
- Mixed-version rollback requires every voter to retain v3 until v4 is fully
  drained; no quorum-only shortcut is permitted.
- Cross-host, power loss, 24h retention and formal performance remain OPEN.
