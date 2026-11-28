# Meta database syscall diagnostic on 523c6f7

A real three-Meta/three-RF3-Data cluster identifies Authority and weighted WAL
as the largest captured Meta write streams. This is diagnostic evidence for
the next implementation; it ships no product change or throughput improvement.
The collector and independent per-process evidence verifier were committed
separately in `523c6f7` ([process diagnostic](multiwriter-process-io-20261128.md)).

## Capture and actual checks

The clean `523c6f7` product was built with CGO_ENABLED=0, GOWORK=off and
-trimpath. Its ELF SHA is
`2f91f52ea1beaee9400767be430a925c2d06f2d26136cd12870990c822193d4a`;
the embedded VCS revision is clean. Module minimum Go is 1.25.0; actual build
was Go 1.26.0. GOMAXPROCS=2/GOGC=200, raw 4KiB, backend Sync, three equal
weighted voters with priorities 100/80/60, external Auth/Gateway and three
Local RF3 Data roots. User workloads/cache remained active. No /data1 writes,
service stops, global mount changes, cross-host or power-loss tests occurred.

The owned 0700 disk4 artifact is
`/srv/compactfs-xfs/disk4/cpfs-meta-fd-20261128.6h6hl2p4/`.
It retains frozen source/ELF/commands, runner and full strace output. After 64
warmup writes, strace attached to every thread of each of the three owned Meta
PIDs; PID/PGID/starttime and two full TracerPid checks preceded writer barrier
release. Each tracer had its own registered process group, was excluded from
product resource totals, and detached in finally cleanup. Capture selected
pwrite64/fdatasync/fsync with -f -ttt -T -yy -s 1. No complete buffer payload
was captured or copied into the repository.

One SDK then performed 1,000 writes, every 64th sampled, followed by full
readback of all 1,000 final files. All writes, all 1,000 full readbacks and 16
samples passed. Independent verification regenerated payload expectations and
checked final RF3 path sets/content. All 14 owned processes (8 services,
3 SDKs, 3 tracers) exited; all three detach checks and a fresh process-group
scan passed. The measured write wall was 17.535s under tracing. It cannot be
compared with the previous untraced 8.825s as product regression or speedup.

## Selected printed-time envelope

The SDK union interval was 17.498182353s, from
1795860527360521112 to 1795860544858703465 Unix ns. Parsers pair unfinished
calls by thread and use both entry-duration and resumed timestamps. The
printed microsecond timestamps/durations are expanded by one last-place unit;
only complete printed envelopes inside the SDK interval contribute below.
This is a conservative rule for printed evidence, not a bound on actual kernel
entry/return times, ptrace observer delay or realtime clock adjustments.

| Three Meta combined | Successful pwrite return bytes | Successful fdatasync | Successful fsync |
| --- | ---: | ---: | ---: |
| Authority DB | 517,373,952 | 48,724 | 12 |
| Weighted WAL | 578,334,720 | 50,594 | 12 |
| Namespace DB | 163,622,912 | 9,159 | 9 |
| Placement DB | 98,217,984 | 3,087 | 9 |
| Total | 1,357,549,568 | 111,564 | 42 |

Authority plus WAL account for 80.712240483% of selected successful pwrite
bytes and 99,318 fdatasync calls. This is not physical-device write traffic,
final file growth, exact per-operation causality or an end-to-end latency
breakdown. The window can include background work, setup and sample readback.
strace -T includes scheduling/probe effects; overlapping durations across
threads/nodes cannot be summed as wall latency or assigned a wall share.

Of 468,393 raw lines, 36,771 unfinished/resumed pairs were joined. The parser
excluded 103 calls before the window, 3 after it and 2 crossing its boundary.
No selected failed/restarted/orphan/unknown calls were silently counted as
successful. All full traces and excluded line references remain available.

## Independent validation and implementation direction

Run/source/data/ownership audit: 69/69 checks. A second actual-grammar parser
independently reproduced all DB counts/bytes/durations and raw classifications:
21/21 checks. Twelve parser fixtures and a separate text/arithmetic/precision
review (35/35) passed. Original v1 analysis/freeze and the precision-clarified
v2 remain separately retained; numeric DB totals agree.

`trace-analysis-v2.json` SHA is
`00b14146382a52a226a5b8b68e75b72480f25b06d7fabcd9605e8fb245f41475`.
`final-freeze-v2.json` SHA is
`f02495aeb9af41a697c266dd62a6d93c048fc1cc356cf59c523b9514fdfdb755`;
root independently rehashed all 32 referenced files with zero mismatches.
These are bounded diagnostic checks, not a formal performance qualification.

Source review confirms that clean post-DirectCommit File.Sync/Close already
use generation satisfaction. Public native Sync intentionally still checks
fresh I/O errors; a transaction-ID cache that skips those explicit calls was
rejected before implementation. Merely deduplicating the 50ms background
namespace timer cannot cover the dominant Authority/WAL stream and is not
implemented as a claimed write-path fix.

The next implementation must reduce actual application-command/transaction
work while retaining quorum, native Sync, replay and fencing, with failure
controls and a fresh matched A/B. Prior rejected native-first/freelist/cohort
candidates remain withdrawn. The historical ~20.6x write gap and full
multi-command group commit remain OPEN, as do migration/operator fencing,
RAID/EC online rebuild writes, cross-host and physical power-loss qualification.
