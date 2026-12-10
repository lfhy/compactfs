# Current-HEAD write-path four-window A/B (2026-12-11)

## Scope

This record binds a four-window write-path comparison to clean source HEAD
`9b90eb14fc3cc63c7ac57ad2c89d6d1fdaa291a2`. The same runner-built product
binary was used in every window:

```text
bde0d62a0020e193330f1a3c2564b46cd36a79a8e964f487193baaa2c6db1973
```

The workload was 10,000 x 4 KiB files at concurrency 8 through independent
writer processes. Each window started a fresh one-Gateway, independent-Auth,
three-weighted-Meta, three-RF3-Data loopback cluster. Metadata reads were
strict and the write boundary was RF3 backend commit, explicit `File.Sync`,
durable mapping, and Close (`CreateDataWriteClose`). No window used ordinary
or create-with-lease fallback: all 10,000 attempts reported `combined` and
`durable_closed`.

The production default remains `PublishCloseCoalesceWindow=0`. This was a
same-host loopback A/B of the explicit server option, not a formal performance
qualification.

## Exact invocation

The runner is retained at
`/srv/compactfs-xfs/disk4/mw-writepath-head-9b90eb14/run-current-head.sh`.
Its effective environment pinned
`PATH=/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin` and `HOME=/root`, then
ran:

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$binary" .
for window in 0 5000 5000 0; do
  python3 -u scripts/benchmark-multiwriter.py \
    --profile writepath \
    --writepath-files 10000 \
    --writepath-writers 8 \
    --meta-publish-close-coalesce-window-us "$window" \
    --build-binary \
    --binary "$binary" \
    --work-root /srv/compactfs-xfs/disk2
done
```

The source report records Go 1.26.0, Linux
`6.12.0-211.73.1.el10_2.x86_64`, two Xeon Gold 6336Y sockets (96 logical
CPUs), the tracked harness SHA-256
`ad947839e591b0d071adaddb65820333ccc4cf6ea6297ee676fd3311a65db9f2`, and a
clean worktree at build time. All test data stayed below isolated
`/srv/compactfs-xfs/disk2` roots.

## Results

| Window | Wall | Stage ops/s | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| off | 78.007307 s | 128.193 | 48,652 us | 76,719 us | 91,686 us |
| 5 ms | 64.948998 s | 153.967 | 35,440 us | 64,195 us | 89,888 us |
| 5 ms repeat | 64.115534 s | 155.968 | 36,149 us | 58,143 us | 75,214 us |
| off repeat | 77.553428 s | 128.943 | 48,652 us | 76,719 us | 89,888 us |

Using the paired median of the two observations in each arm:

- wall was `77.780368 s -> 64.532266 s`, about 17.03% lower;
- stage throughput was `128.568 -> 154.968 ops/s`, about 20.53% higher;
- p50 was `48,652 -> 35,794.5 us`, about 26.41% lower;
- p95 was `76,719 -> 61,169 us`, about 20.27% lower; and
- p99 was `91,686 -> 82,551 us`, about 9.96% lower.

Every cell completed with `success=true`, zero stage failures, 10,000/10,000
`durable_closed`, and full readback. Each report also passed the runner's
independent three-Data path-set and per-object SHA-256 correlation checkpoint
for 20,000 physical RF3 object files. That checkpoint is content correlation
only; it is not a per-success receipt transcript in the benchmark report.
Every cleanup returned no errors and no owned process remained running.

## Evidence

The four retained roots are under `/srv/compactfs-xfs/disk2`:

| Arm | Root | Report SHA-256 | Summary SHA-256 | Manifest SHA-256 |
|---|---|---|---|---|
| off | `cpfs-multiwriter-benchmark-laepbd7v` | `b5d66cf1...` | `221b0924...` | `705130fb...` |
| 5 ms | `cpfs-multiwriter-benchmark-1dov_bym` | `661b0375...` | `bb272a0c...` | `4caf3f19...` |
| 5 ms repeat | `cpfs-multiwriter-benchmark-kjpyvkgb` | `acb2ac06...` | `76b5ab3c...` | `3e369e32...` |
| off repeat | `cpfs-multiwriter-benchmark-3v7l71cl` | `834c407a...` | `58a8a173...` | `90141533...` |

The successful runner log is
`/srv/compactfs-xfs/disk4/mw-writepath-head-9b90eb14/run-current-head.log`
(SHA-256 `da0546ab0e118159e59e648153ab3e7535d5579ad8e2fc43096d13e5b9f5c894`).
The first runner attempt is retained separately at `run.log`: it failed before
any benchmark window because the service environment omitted
`/usr/local/go/bin`, so no result from that attempt is counted.

## Qualification boundary

This is one same-host loopback, four-window diagnostic matrix. It is not formal
performance, cross-host, physical power-loss, torn-write, 24-hour retention, or
cross-Client/FUSE qualification. The positive result does not change the
default: coalescing remains opt-in at 0. A non-zero recommendation still needs
the recorded crash-prefix evidence to be considered together with client and
deployment requirements.

