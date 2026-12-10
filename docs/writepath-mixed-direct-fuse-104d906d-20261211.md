# Mixed direct + FUSE write lane at `104d906d` (2026-12-11)

## Scope

This run exercises one simultaneous same-host product cell:

- 24 independent SDK processes on the scalar `CreateDataWriteClose` lane;
- one real `compactfs mount --foreground` kernel-FUSE process owning 8 independent POSIX writers;
- 10,000 new flat 4 KiB files total, split 7,500 direct / 2,500 FUSE by writer share;
- disjoint prefixes and one shared start marker aliased into both lane barriers;
- full SDK and FUSE readback after the measured window;
- product default RF3/Sync/Lease/Fencing/CAS/close semantics unchanged.

This is a normal-operation, same-host loopback diagnostic. It is not an interleaved A/B, optional-scheduler comparison, crash/power-loss test, cross-host result, RAID/EC result or formal performance qualification.

## Provenance

- clean source commit: `104d906d04b514891bea2e430734ee17883cfa56`
- work tree: clean (`git_status_clean=true`)
- runner-built product ELF: `eb16764b95fa6f70c0b7c61a30ab664d775035e7cafb99cc8f80e5f90665d1bd`
- direct helper: `e355eb9020104dc0f058b92cf9fe0b0077c5b6c0ac7d18ce567148c30dcfb028`
- FUSE helper: `bc0096d9951f4af0550a6b972e51720dd5a68036685518f514ac9408b4d4043c`
- host load average at start: `11.76 5.80 4.42` on a 96-logical-CPU host
- work root: `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-f3m9ws3y`
- report SHA-256: `78137bbffbbb37957e83195d6597695a20b369a9a7301270c93877dde8589b6a`
- summary SHA-256: `eefdcddf85bddfada4e43273899d8cfe1c9d8e0b6873d4c0e64bbc4e23c1c0fc`
- started/finished UTC: `2026-12-10T22:23:32.790053707Z` / `2026-12-10T22:25:33.775828792Z`

The recorded command was:

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/benchmark-multiwriter.py \
  --profile mixed \
  --work-root /srv/compactfs-xfs/disk4 \
  --build-binary \
  --min-free-gib 100 \
  --max-total-hours 2
```

## Result

The stage is a scoped functional PASS: `success=true`, `error=null`, one measured cell, 0 failures, 10,000/10,000 verified, shared start true, lane overlap true and cleanup with no live owned process.

| Lane | Files | p50 | p95 | p99 | max | Observed interval | Approx. lane files/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| direct SDK | 7,500 | 141.704 ms | 270.899 ms | 352.423 ms | 559.507 ms | 48.692 s | 154.03 |
| kernel FUSE | 2,500 | 88.113 ms | 1.880015 s | 2.252202 s | 2.743491 s | 82.203 s | 30.41 |
| heterogeneous combined | 10,000 | 126.156 ms | 321.065 ms | 1.971455 s | 2.743491 s | 82.203 s | 121.65 |

The lane rates are descriptive division by each lane's measured interval. The combined latency uses exact samples from two different client paths and is only a completion-tail diagnostic, not a comparable per-operation service-time distribution.

The stage wall was `90.935147 s`; the union of worker measurement windows was `82.202637 s`, so the reported stage/global rates are `109.968` and `121.651` files/s respectively.

## Integrity and cleanup

- direct: 7,500/7,500 operations, 7,500 read back, 0 failures; all 7,500 results used the `combined` path and all were `durable_closed`.
- FUSE: 2,500/2,500 operations, 2,500 read back, 0 failures.
- FUSE recorded 36 `close(2)` EINTR outcomes; it does not retry them after an explicit fsync, and every file still passed byte readback.
- RF3: 20,000 new backend object paths were identical across all three Data roots and every path's SHA-256 matched.
- no owned server/writer/FUSE process remained; all recorded Meta/Data/Gateway/Auth ports were free and the FUSE mount was absent after shutdown.

## Interpretation

This closes the harness question left open by the FUSE-only and direct-only profiles: both client shapes can run concurrently against one product cluster with independent readiness, a shared release, full readback, RF3 content correlation and clean unmount.

It does not show that the mixed workload is fast or that one client shape caused the other to slow down. The FUSE lane's p95/p99 and observed rate are materially worse than the older standalone FUSE baseline, while this run's start load average was already high. A same-HEAD, same-ELF comparison must therefore measure standalone direct c32, standalone FUSE c8 and the mixed cell under the same host window, then use block/CPU profiles to attribute the long tail. No default or product write-path decision changes from this single run.

Still OPEN: repeated/interleaved mixed cells, scheduler A/B, 100k/1M, crash-prefix, cross-host, physical power loss, torn writes, 24 h and formal performance.
