# Foreground write scheduling and raw codec deployment (2026-12-15)

## Observed bottleneck

The local RAID0 `server meta --local-export` owner and the GPU `/cpfs` client
were profiled on the real remote path before changing the wire protocol. The
GPU-to-owner RTT was about `0.14 ms`; a 64 MiB trace showed raw `fdatasync`
calls in the sub-millisecond range. A `perf` sample taken during a 256 MiB
write instead put about 99% of samples in the independent codec worker's
`gzip.Encode`/`compress/flate` stack. This is not evidence that JSON control
frames or HTTP headers are the dominant wait.

## Source change

`fs/core` now counts the raw admission/submission portion of staged writes with
an atomic `foregroundWrites` hint. While that count is non-zero, the staged
compaction queue polls with the existing bounded 2 ms yield instead of encoding
on the same CPU/NVMe path. The count deliberately ends before a History write's
subsequent synchronous flush; otherwise foreground Write would wait for a
compactor that was waiting for foreground Write to finish. `writer.Store.UnderPressure`
still bypasses the yield so raw pins can be retired and capacity cannot deadlock.
The counter is a local scheduling hint only: it does not participate in
namespace/CAS, Lease/Fencing, Sync, fsync, ACK, or recovery decisions.

An initial pre-fix `go test ./fs/core` run was interrupted after more than nine
minutes while the History wait cycle was being diagnosed; it is not reported
as PASS. After narrowing the counter scope, `fs/core` and `fs/option` passed,
the focused race passed, and the full `CGO_ENABLED=0 GOWORK=off go test ./...`
plus `go vet ./...` and pure-Go build all passed. The old pre-fix run remains
documented only as the regression that exposed the wait cycle.

## Codec choice for this deployment

The live local-export volume is explicitly switched from `compression.codec =
gzip` to `raw`. `raw` is already a registered per-chunk representation, so new
chunks bypass the codec worker. Existing gzip/lz4/zstd references remain
readable through the built-in decoder registry; no volume-format migration or
global compatibility claim is needed. This increases physical bytes for
compressible data, so it is a performance-first deployment choice, not a
general default for every volume.

The Files compatibility protocol still negotiates a 4 MiB `MaxIO` window. A
client-issued 4 MiB `WriteAt` can use one body/plan/ACK; FIO with `bs=1M`
cannot be merged after the fact without delaying POSIX `WriteAt` completion.
The client therefore keeps explicit request boundaries and integrity checks.
An optional future batch/writev API would need per-window hashes, ACKs and the
same fsync boundary; changing HTTP to JSON-RPC is not justified by the profile
above.

## Evidence boundary

One same-spec GPU diagnostic is run only after the code deployment and raw
configuration switch. It is a real storage-host↔GPU path check, not a stable
benchmark, cross-physical-host proof, power-loss proof, or formal performance
qualification.

## Deployment and one post-change diagnostic

Source commit `532c6513` was built with `CGO_ENABLED=0 GOWORK=off`; the local
ELF SHA-256 is
`1e824bf5b4b2337e3e1e6a2130161b4a86921388ecfb2a8104ea5aee66765397`.
That ELF now runs on the local `server meta --local-export` owner and its
storage-host client, and on the `gpu-t1.ihep.ac.cn` `/cpfs` client. The GPU
rollback copy is `/usr/local/bin/compactfs.pre-532c6513`; the independent
`/mnt/cpfs-fio` client was not restarted. The live local configuration backup
is `/srv/compactfs-xfs/disk4/cpfs-foreground-raw-20261215/compactfs.toml.pre-raw`.

The single post-deployment diagnostic used a temporary hidden file on GPU:

```text
fio --rw=write --bs=1M --size=256M --iodepth=32 --direct=1 --ioengine=libaio
fio --rw=read  --bs=1M --size=256M --iodepth=32 --direct=1 --ioengine=libaio
```

The write result was `91.4 MiB/s` (`95.9 MB/s`, 2.800 s) and the read result
was `112 MiB/s` (`117 MB/s`, 2.294 s), both `err=0`. The write and read SHA-256
was
`ca137e316dfcbadc8413310d18f20f00ea245119438ebfd156a6d5af86bc29b4`;
the temporary file was removed. `findmnt` reports `fuse.compactfs` and
`df -Th /cpfs` reports `14T` with `14T` available (206 MiB used). Raw mode
improved the read path and removed the new-write gzip worker, but this one
sample still leaves the approximately 100 MB/s write target open. The raw
diagnostic transcript is retained at
`/srv/compactfs-xfs/disk4/cpfs-foreground-raw-20261215/gpu-fio-532c6513.txt`.

## Old benchmark cleanup and boot route

After the diagnostic, the two stale benchmark environments were stopped by
exact command identity: the `cpfs-remote-20261214` gateway/Meta/Data/Auth and
gzip compute on ports `7410`/`7411..7413`/`7420`/`7430`/`7440`, and the
`cpfs-fio-bench-20261214` gateway/Meta/Data/Auth on `7450`/`7451`/`7452..7454`.
Their `/mnt/cpfs-fio-local` and `/mnt/cpfs-fio-direct` mounts were unmounted.
No benchmark directory or data was deleted.

GPU's root `@reboot` crontab remains a single call to
`/usr/local/sbin/compactfs-mount-cpfs`; that script was corrected from the
stale `http://192.168.68.254:7420` endpoint to the live local-export endpoint
`http://192.168.68.254:7480`. The old script is retained as
`/usr/local/sbin/compactfs-mount-cpfs.pre-7420`. GPU `/cpfs` was then remounted
through `7480`, and no `7420` client or listener remains. Future diagnostics
must use only the existing local-export `/cpfs` path; the stopped benchmark
environments are not valid test targets.

## Current-only post-cleanup sample

After the old environments were stopped and the GPU boot route was corrected,
the only remaining diagnostic target was GPU `/cpfs` through `7480`. The same
single-job FIO shape (`256MiB`, `bs=1M`, `iodepth=32`, `direct=1`, `libaio`)
measured write `91.4 MiB/s` (`95.8 MB/s`, 2.801 s) and read `108 MiB/s`
(`113 MB/s`, 2.369 s), both `err=0`. The matching SHA-256 was
`3398def5ff471d987012aec0294d007c9f69535c2cc1cb82b034aad199fbd4f3`; the
temporary file was removed and the final mount still reported `14T`
`fuse.compactfs`. This is the current-only operational sample. It does not
show a material uplift over the prior raw sample, so the approximately
100 MB/s write target remains open.
