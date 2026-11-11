# Native SPDK object service

`compactfs-spdk` is an independent C process that stores backend objects directly
on SPDK bdevs. The Go application remains `CGO_ENABLED=0` and connects through a
private Unix socket using `fs/backend.NewSPDK`. See the [Go integration
instructions](../../docs/spdk-backend.md) for CLI/TOML and export configuration.

This first format is experimental and append only. Delete and replacement retain
old extents; physical capacity is never reclaimed. A full log or full key index
returns a diagnostic `ENOSPC` error. This implementation is suitable for bounded
experiments; continuous operation requires a future compaction/reclamation
implementation. It does not aggregate disks into a kernel block device or create
a filesystem on them.

## Build

Use an independently built SPDK SDK; no packages, drivers or hugepages are changed
by this Makefile. The implementation was built against SPDK v26.09.

```bash
make -C native/spdk SPDK_ROOT_DIR=/absolute/path/to/spdk
bin/compactfs-spdk --help
```

The result is `bin/compactfs-spdk`. The SDK's own static dependencies must be
available to the linker. For an isolated SDK sysroot, pass its library directory
through `LIBRARY_PATH` when building. Generated object and dependency files stay
in this directory and are ignored by Git.

## Explicit initialization and startup

The operator owns bdev configuration, exclusive device access and any driver
binding. The daemon never scans a device list to choose storage: `--members` must
name the complete ordered bdev list from the supplied SPDK configuration. Support
is limited to 1–16 members with 512-byte or 4096-byte logical blocks. Device order,
UUID, capacity and logical block size are part of the persistent format and must
remain unchanged.

Use stable bdev UUIDs. For NVMe namespaces without a hardware UUID/NGUID, put
`bdev_nvme_set_options` with `generate_uuids: true` **before**
`bdev_nvme_attach_controller` in the SPDK JSON. For an AIO test bdev, supply an
explicit `uuid` to `bdev_aio_create`. A randomly regenerated bdev UUID deliberately
fails the next recovery identity check. Include only the operator-approved PCI
controllers in the JSON and the SPDK PCI allowlist.

For example, with `store.json` already defining `Disk0n1` and `Disk1n1`, and the
operator having selected reactor CPUs and memory:

```bash
bin/compactfs-spdk -c store.json -m 0x1000000 -s 1024 \
  -r /run/compactfs-spdk.rpc --members Disk0n1,Disk1n1 --format

bin/compactfs-spdk -c store.json -m 0x1000000 -s 1024 \
  -r /run/compactfs-spdk.rpc --members Disk0n1,Disk1n1 \
  --socket /run/compactfs-spdk.sock --max-clients 128
```

These examples do not perform driver setup. Native NVMe needs SPDK DMA memory and
a suitable driver/IOMMU configuration chosen by the operator. Isolated regular
file AIO tests can instead pass `--no-pci --no-huge`; those tests exercise the
format and protocol, not native NVMe performance. Memory must cover the SDK's
bdev pools plus active bounded DMA buffers; too little memory fails startup.
DMA allocations permit any NUMA node. Socket workers retain the process's initial
CPU allowance with reactor CPUs removed when possible.

`--format` is a separate, destructive command and exits after flushing the new
format. Ordinary startup never formats. It refuses any recognized valid prior
format unless the exact previous identity is explicitly provided:

```bash
bin/compactfs-spdk -c store.json -m 0x1000000 -s 1024 \
  -r /run/compactfs-spdk.rpc --members Disk0n1,Disk1n1 \
  --format --replace-identity spdk-v1:PREVIOUS-STORE-UUID
```

Every recognized member must match that old store UUID. This command creates a
new store UUID; data from the old identity is no longer addressable. Formatting
multiple disks is not one atomic transaction: an interrupted initialization may
leave partially initialized members and requires explicit operator repair.

The service prints `ready spdk-v1:UUID ...` after all members recover and the
socket workers start. Record that identity in `ExpectedIdentity` (or the CLI
SPDK identity option). The socket is created mode `0600`; an existing path is
refused. Clean shutdown removes only the service's own socket inode. Following
`SIGKILL`, the operator must verify the old process is gone and remove its stale
socket path before restarting. Do not run two daemons against the same bdevs.

`--max-clients` defaults to 128 and cannot exceed 128. Each persistent connection
occupies one worker: set the aggregate Go connection pools no higher than this
bound, with headroom for other clients. Idle connections have no receive timeout;
shutdown explicitly cancels them. A stalled socket send has a 30-second timeout.
`--max-entries` defaults to 1,048,576 and includes tombstones. Use the same or a
larger limit when reopening; a smaller bound than the stored key count rejects
recovery.

## Persistent confirmation and recovery

Each key hashes to one member with CRC32C modulo the fixed member count. A member
serializes its mutations; different members can commit concurrently. A request
streams through fixed-size DMA write slots, including unknown-length uploads.
No whole-object upload or download allocation is required.

GET reads a DATA header and payload together in a bounded window that never
crosses the committed extent's COMMIT block or the device boundary. Each read
window is at most 1 MiB + 4 KiB and shrinks to the DATA region for small objects;
empty objects do not request a buffer. Legal short or uneven DATA frames retain their
actual cursor increments; prefetched later DATA bytes are not consumed as part
of the current frame. Header/sequence/generation, frame CRC32C and whole-object
CRC32C checks remain unchanged. This changes neither CSP1 nor the v1 disk format.

The first DATA frame reuses the upload's rolling CRC at that exact frame
boundary, because the object prefix contains only that frame. GET computes and
checks the actual first-frame CRC before using it as the whole-object prefix
CRC. Later frames retain separate frame and whole-object updates, and upload
trailer and final object CRC checks remain required. This avoids a duplicate
payload scan for the first frame without trusting an unverified stored CRC.

Each member owns two fixed 1 MiB + 4 KiB DMA write slots. BEGIN completes
synchronously before upload DATA starts. DATA writes use alternating slots, so
receiving and checksumming the next block can overlap the preceding block's I/O;
a slot is reused only after its completion. The member writer still serializes
whole mutations. The service waits for every DATA write before flushing and
writing COMMIT, and drains pending writes on every failure or disconnect before
releasing the writer. I/O failures retain priority over a later invalid upload
CRC and disable further mutations until restart. This bounds active DATA
requests at two per member; it does not prescribe physical NVMe queue depth,
because a bdev request may be split by the device's transfer limit.

Valid uploads receive payload directly into the available DMA write slot and
update the upload CRC over those newly received bytes. Wire frames can cross
native DATA boundaries; each receive is bounded by both the wire frame and the
remaining slot space. This removes the intermediate 64 KiB copy on the valid
path without claiming a fixed number of socket system calls: short socket reads
still loop. Rejected uploads and requests that encounter an error consume the
remaining body through the bounded scratch buffer, retaining framing, CRC and
connection reuse behavior. A slot is joined before receiving into it; a partial
receive closes the stream and drains earlier writes before releasing the writer.

Each socket worker lazily owns a separate GET DMA workspace, reusing it across
requests and connections. It grows only when needed, up to 1 MiB + 4 KiB. At 128
workers the steady GET workspace limit is 128.5 MiB per service, with old and new
buffers briefly coexisting during growth, plus two write slots per member.
BEGIN reserved bytes and all existing header/padding clearing remain intact.
Workers release their GET buffers before announcing exit; only after all workers
join does shutdown release member write slots, bdev channels and descriptors.

A successful mutation has this confirmation boundary:

1. Write BEGIN and all data frames; validate the upload's final size and CRC32C.
2. Complete data I/O and flush the member.
3. Write COMMIT and flush it.
4. Write the alternating durable prefix anchor and flush it.
5. Publish the preallocated index entry and return the successful response.

The index slot and key memory are reserved before writing BEGIN, so a committed
anchor cannot subsequently fail because index capacity or allocation ran out.
For an NVMe bdev with volatile write cache enabled, the service submits NVMe
passthrough FLUSH (the bdev module supplies the namespace ID); it does not rely on
SPDK's optional/default no-op NVMe bdev flush setting. Bdevs reporting no volatile
write cache need no physical flush. Other bdev types use their bdev flush
implementation, including the file-backed AIO test path.
For a direct NVMe bdev advertising no volatile write cache at open, the empty
flush returns in the worker after all prior writes complete, avoiding a message
and condition-variable round trip. This fast path is restricted to direct NVMe;
other bdev types retain their original path. Capabilities remain fixed while the
descriptor is open; device events stop the service and require reopening.

Every member contains a versioned superblock with a store UUID and the complete
ordered UUID/geometry list. Startup validates **all** superblocks before writing
any recovery marker. Two checksummed prefix anchors select the latest valid
committed prefix. Recovery validates the sequence, BEGIN/DATA header/COMMIT
checksums, generation and extent boundaries through that prefix, rebuilding the
index. Corruption inside it fails startup; unanchored tail data is ignored and
its start is invalidated before serving. If the newest anchor is torn, the older
valid anchor remains usable. An I/O failure disables further mutations on that
member until restart; an unsuccessful/unacknowledged mutation can become visible
after restart if its anchor completed. Callers must treat a lost response as an
unknown outcome.

Recovery validates log structure, not every stored payload byte. GET validates
each payload frame and the complete object's CRC32C; a full read of retained
objects is needed for a content scrub. CRC32C detects corruption, not malicious
modification. The existing chunk layer retains its own object integrity checks.

GET fixes an extent before streaming. Replacement and Delete publish a new
extent/tombstone and do not alter the older bytes; an already open GET can finish
with its original content. The index lock protects only in-memory metadata and
is released before socket or device waits. LIST snapshots and sorts visible
keys; its memory is bounded by the configured key count, not by object size.
Shutdown closes admission and active sockets, waits for every worker and I/O
waiter, and only then releases channels and bdev descriptors.

## CSP1 private socket protocol

A connection processes one request at a time. Integers are big endian; the fixed
32-byte header is `magic[4]="CSP1", op:u16, status:u16, keylen:u32,
reserved:u32, size:u64, crc:u64`. Request status/reserved/crc are zero. Responses
use keylen/reserved zero, echo the operation, and carry standard CRC32C in the low
32 bits (upper 32 bits zero). The check vector `123456789` is `e3069283`.

Operations are HELLO=1, PUT=2, IMMUTABLE=3, GET=4, STAT=5, DELETE=6, LIST=7.
Status is OK=0, not-found=1, already-exists=2, invalid=3, I/O=4, corrupt=5.
Errors contain at most 4096 message bytes described by header.size.

- A request header is followed by key bytes (at most 4096). PUT/IMMUTABLE then
  send `[u32 length, bytes]` frames, each at most 1 MiB, a zero-length terminator,
  and `[u64 total, u64 crc]`. Header.size is the expected size or `UINT64_MAX`.
  A source failure closes the connection without publishing. Rejected valid
  uploads are drained before an error response, permitting connection reuse.
- HELLO returns `spdk-v1:UUID` as its body. PUT/IMMUTABLE/DELETE success has no body.
- GET returns the stored size/CRC and exactly that many raw body bytes. Clients
  verify the complete stream before reuse; cancellation or an early Close
  discards the connection.
- STAT returns stored size/CRC and an 8-byte Unix-nanosecond timestamp.
- LIST returns a zero size/CRC header followed by
  `[u32 keylen, u64 size, u64 mtime, u64 crc, key]` records and a zero key length.

The private socket relies on filesystem permissions; it does not add a network
listener, TLS or distributed authentication. This protocol and the little-endian
on-disk format are separately versioned; changing either requires an explicit
format/protocol decision.

## Verification

The native regression runner creates only new regular AIO image files under a
new owned directory; it never accepts a device path or changes drivers:

```bash
python3 native/spdk/test_aio.py --binary bin/compactfs-spdk \
  --output /data1/NEW-OWNED-SHORT-PATH
```

It keeps its images, logs and JSON report for review. Unix socket path length
limits apply to the output path. The run includes a 31-second idle-connection
check and allocates 1 GiB of non-hugepage SDK memory while each daemon runs.
It also constructs legal uneven v1 frames in its own stopped regular image,
checks empty/page/1 MiB boundaries, and patches only owned images to verify GET
still rejects corrupted headers, frame data and whole-object checksums.

Before real devices, use owned AIO image files with explicit UUIDs to verify
format/reopen, the Go client's streamed reads, unknown-size uploads, immutable
conflicts, replacement/Delete with an open reader, interrupted upload, restart,
capacity failures and orderly shutdown. The independent
[verification runner](../../scripts/verify-native-backend.go) connects to an
already running service; it never starts/formats/stops a service or device and
can recheck its synced acknowledged-object manifest after a restart.

Hardware measurements must identify native NVMe versus AIO, member order, CPU
mask/worker affinity, NUMA/DMA memory, cache/VWC, object/chunk sizes, concurrency,
confirmation boundary and complete data verification. A raw bdevperf result is
not a backend or FUSE throughput result.
