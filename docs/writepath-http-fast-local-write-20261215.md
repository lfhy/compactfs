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

No throughput result is claimed by this source change yet. The next deployment
must record the exact ELF, request-path counters, write/read result, SHA and
cleanup state; any result remains real storage-host↔GPU diagnostic evidence,
not cross-physical-host, power-loss or formal-performance qualification.
