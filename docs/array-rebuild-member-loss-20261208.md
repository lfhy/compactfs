# RAID5 rebuild loses two more members: fail closed, then resume (2026-12-08)

## Scope

This record closes one scoped online-failure row: a background rebuild is already
using an empty replacement member, then two more healthy members are lost before
the replacement can hold data. It proves the rebuild stops at a resumable
cursor instead of publishing a guessed layout, and that restoring the members
lets the same state directory finish.

It is same-host real `backend.Local` member directories with path-level member
removal. It is not a physical hot-swap, torn write, device EIO, degraded-write
qualification, cross-host or power-loss result.

## Scenario

```text
raid5, n=4 (3 data + 1 parity), four real Local member trees
12 seeded objects of 0/1/4097/64 KiB+3 bytes
member-0 replaced by an empty tree; rebuild starts and initializes its superblock
two healthy members (member-1, member-2) are detached while the rebuild is paused
rebuild resumes: only 1 of 3 required data shards remains readable
```

`Local` recreates a missing root on the next `Put`, so the test renames each
member tree aside and leaves a regular file at the configured path. That keeps
the member genuinely unavailable until the operator restores it; a plain
directory rename would silently resurrect a detached member.

## Observed behavior

- `RunRebuild` stops with `ErrArrayUnavailable` at the first object it cannot
  decode; durable state becomes `failed` with `failed=1`, a non-empty
  `last_error`, `total=12` and the previous success in `cursor` (`processed`
  does not count the failed object).
- Restoring both member trees and re-running with the same state directory
  resumes after the cursor and reaches `complete` with `failed=0` and
  `processed=12`.
- `repaired` equals `total - processed_at_failure`, so the redo is bounded by the
  failed object plus the remaining tail rather than a full rescan.
- A reopened array reads every seeded payload byte-identically.

Commands:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -run '^TestArrayRebuildMemberLossFailsClosedAndResumes$' -count=1  PASS 0.20s
CGO_ENABLED=0 GOWORK=off ... -count=3                                                                       PASS 0.42s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend -run '^TestArrayRebuildMemberLossFailsClosedAndResumes$' PASS 1.26s
```

## Why no production code changed

`RunRebuild` already persists the cursor after each successful repair, stops on
the first non-`ErrNotFound` repair error, and resumes from that cursor. The new
test fixes that contract in place for a second failure during an active repair
window. Selected-group writes keep the existing fail-closed rule; degraded
writes are still rejected by default and no volume format changed.

## Remaining OPEN

- physical hot-swap, real device EIO/short write/torn write, and member loss
  during a concurrent degraded read;
- sustained-write throughput and latency matrix during a real rebuild with disk
  Data (current write-window test is correctness-only);
- commit-record replication that fails after the primary publish still has no
  automatic convergence policy beyond fail-closed reads and explicit `Repair`;
- cross-host and power loss.

