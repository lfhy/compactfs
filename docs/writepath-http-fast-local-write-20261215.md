# Local-export fast HTTP write path (2026-12-15)

## Why the GPU write was slow

The current GPU `/cpfs` client uses the local-export compatibility protocol.
For every FUSE write window it previously issued one WebSocket `write.plan`
call and then one HTTP PUT/ACK. System-call tracing showed that the raw 4 MiB
disk writes and `fdatasync`/directory syncs were sub-millisecond to roughly
2 ms, while the request cadence was dominated by the control/data round trips.
Reads were already about 105 MB/s on the measured link; the observed write was
about 70–76 MB/s. This is a source-level diagnosis of the current deployment,
not a formal throughput qualification.

## Implementation

`VolumeInfo.FastLocalWrite` is an additive capability advertised only by the
static-identity, local `server meta --local-export` service. A capable client
sends each bounded write window as one HTTP POST to `/v1/files/write`.
`cluster.SignIdentityRequest`/`VerifyIdentityRequest` MAC the target, session,
handle, offset, length, body hash and request ID with the existing static
identity secret. The server still performs principal/admission/Gate checks,
live session and handle ownership checks, write-epoch/lease checks, full body
length and XXH3 validation, bounded body admission, `beginMutationLocked`, and
the existing `DataFile.WriteAt` durability path. The response is receipt-MACed
with the same identity secret.

The old `write.plan` + HTTP PUT path remains the fallback when the capability is
absent. Reconnect rejects capability withdrawal. A bounded per-session request
ID fence rejects duplicates while retaining only `MaxPlans` completed IDs;
session close releases the retained keys. No volume format, placement, RF3,
Lease/Fencing, mapping/CAS, `fsync` or confirmation boundary changed.

## Validation scope

Focused static-MAC tamper tests, local Files fast-write/readback tests, the
local-export shared-namespace test, affected package normal/race tests, vet,
and pure-Go repository build are required. Do not rerun old single-writer
benchmarks, fixed-replica/RAID/EC matrices, or GPU FIO until this source change
is deployed and only one current-path diagnostic is justified.

## Deployment and current-path diagnostic

The committed ELF `412d8f95` (SHA-256
`a45a8c9bd39197b347535e7bf4b1f6469ea56d0bea63bdf12932625be4c6d453`) is the
running local-export owner and GPU client binary. The owner is the single
`server meta --local-export` process on `192.168.68.254:7480`; GPU `/cpfs`
reports `fuse.compactfs` and `14T` through the same namespace. The storage
client on the host still has an older deleted process image and was not
restarted, so this result is intentionally bound to the GPU client and owner
above.

One current-path write diagnostic was retained (the same path was sampled only
to check that the first short-window result was not representative):

```text
fio --name=probe2 --filename=/cpfs/.probe2/f.bin --size=256M --bs=1M \
  --rw=write --iodepth=16 --ioengine=libaio --direct=1 \
  --runtime=8 --time_based --output-format=json
bytes=907018240  runtime=8058ms  error=0
bw_bytes=112561211  bw=112.561 MB/s (107.347 MiB/s)  iops=107.347
readback SHA-256=b1627d6deb75eaef62225135309caac9bbadb31cd0957ebd450db8b10a09f057
```

The temporary file was read back and removed; `df -Th /cpfs` remained
`14T fuse.compactfs`. GPU `eno1` reports `Speed: 1000Mb/s`, whose theoretical
payload ceiling is about 125 MB/s. Thus 112.6 MB/s is approximately 90% of the
link ceiling and meets the requested 100 MB/s class on this 1GbE host. This is
one real storage-host↔GPU diagnostic, not a stable qualification, a
cross-physical-host result, a power-loss result or formal performance claim.
No old benchmark, fixed-replica/RAID/EC matrix or long test was rerun.
