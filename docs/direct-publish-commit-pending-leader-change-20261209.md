# Direct publish_commit pending range across a real Meta leader change

Date: 2026-12-09
Source: `e805595e` (`/root/compactfs-directswitch`)
Product ELF: `/srv/compactfs-xfs/disk4/mw-direct-pending-20261209/compactfs`
ELF SHA-256: `83382408b9ea8d575e25f2b376f92e3269f1ad9c506ce7518bce55001d333f1c`

## Scope

This closes the remaining non-external direct/session gate: a direct writer has
completed all three RF3 uploads and holds three verified Data receipts, but its
`direct.publish_commit` ordered Authority range has not committed when the Meta
leader is SIGKILLed. The range is durable only in the old leader's weighted-Raft
log. The two followers never receive it.

The test uses a real product ELF, three real Meta processes and three real Data
processes with RF3 placement. Both follower Meta endpoints are owned loopback
relays; the relays inspect WebSocket `authority.raft` append frames and drop only
the frame whose command payload binds the uploaded chunk's raw hash. Heartbeats,
read barriers and node registration continue. This is same-host process
evidence, not cross-host networking.

## Test sequence

1. Three Meta and three Data processes start from a fresh `server init` config;
   a baseline file is written and read back.
2. A paused writer performs `direct.begin` -> `direct.prepare` -> three RF3 PUTs.
   Each receipt is verified against its Data node's receipt key. It deliberately
   does **not** call `direct.publish`, so neither the placement record nor the
   namespace mapping exists.
3. Both follower relays are armed with the run's chunk raw hash (the retained
   first failing run used `36d9ad37dea6d11739520a77b1748c07`; each run hashes
   fresh random payload). The writer calls the combined
   `direct.publish_commit` with object ID and receipts.
4. The relay observes the ordered range:
   - `placement` (chunk record keyed by the raw hash),
   - `namespace` (v6 batch containing the same hash inside its encoded value),
   - `writerlease` v3 release.

   Both followers drop that append. The old leader has already persisted the
   complete range locally but cannot obtain a quorum acknowledgement.
5. The old leader is SIGKILLed. The remaining two Meta processes elect a
   replacement at a higher term. Its activation fence advances
   `Last/Committed/Applied` beyond the old applied cut; no replacement command
   contains the target hash, and no namespace mapping for `pending-range.bin`
   exists.
6. `assertOldSessionFenced` proves the committed baseline is byte-identical,
   old `direct.begin`/`direct.commit`/`direct.publish_commit` return `EBADF`,
   `writerlease.list` is empty for the old session, and the old published plan
   returns `ESTALE`.
7. `assertReplacement` proves a fresh writer opens the same inode/range, acquires
   a higher fence before the old lease expiry, commits a new mapping, and reads
   it back. The old baseline remains readable throughout.

## Test-harness corrections retained

The first version of this test armed the relay with `paused.objectID`. That is
wrong: the placement command keys the chunk by raw hash and the namespace batch
contains the hash inside a base64 operation value, not the prepared object ID.
The test therefore observed a successful `publish_commit` and a committed
mapping (leader raft sequences 21-23). That run is retained as a negative: it
proves the assertion is not a tautology and that the relay must bind the raw
hash.

The helper also initially called `direct.publish` before `publish_commit`,
which had already committed the placement record. The final helper stops after
the three RF3 PUTs and uses the combined `direct.publish_commit` path, so the
uncommitted range genuinely contains placement + namespace (+ fused release).

## Commands

```sh
cd /root/compactfs-directswitch
gofmt -w cmd/server/hashicorp_paused_writer_linux_test.go \
  cmd/server/meta_publish_commit_range_process_linux_test.go

CPFS_META_RESTART_BINARY=/srv/compactfs-xfs/disk4/mw-direct-pending-20261209/compactfs \
CPFS_META_RESTART_WORK_ROOT=/srv/compactfs-xfs/disk4/mw-direct-pending15-20261209 \
CPFS_META_RESTART_KEEP=1 CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMetaDirectPublishCommitPendingRangeSurvivesLeaderKill$' \
  -count=1 -v -timeout=5m

CPFS_META_RESTART_BINARY=/srv/compactfs-xfs/disk4/mw-direct-pending-20261209/compactfs \
CPFS_META_RESTART_WORK_ROOT=/srv/compactfs-xfs/disk4/mw-direct-pending16-20261209 \
CPFS_META_RESTART_KEEP=1 CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMetaDirectPublishCommitPendingRangeSurvivesLeaderKill$' \
  -count=3 -v -timeout=10m

CPFS_META_RESTART_BINARY=/srv/compactfs-xfs/disk4/mw-direct-pending-20261209/compactfs \
CPFS_META_RESTART_WORK_ROOT=/srv/compactfs-xfs/disk4/mw-direct-pending17-20261209 \
CPFS_META_RESTART_KEEP=1 CGO_ENABLED=1 GOWORK=off \
go test -race ./cmd/server \
  -run '^TestMetaDirectPublishCommitPendingRangeSurvivesLeaderKill$' \
  -count=1 -v -timeout=8m
```

## Results

| Gate | Result |
| --- | --- |
| focused `-count=1` | PASS 3.49s |
| focused `-count=3` | PASS 3.29 / 3.47 / 3.37s (`ok 10.146s`) |
| focused `-race -count=1` | PASS 3.70s (`ok 4.768s`) |
| `go test ./cmd/server -count=1` | PASS 52.163s |
| full repository `go test ./...` | PASS, 54 packages, `cmd/server` 69.320s, `EXIT=0` |
| `go vet ./...` / pure-Go build | PASS; rebuilt `bin/compactfs` SHA-256 equals the product ELF `83382408…` |

Each passing run writes under its isolated disk4 root:

- `pending-range-evidence.json` — old/new leader, before/after status, exact
  pending raft entries (payload bound by hash), object ID, chunk hash, receipts.
- `paused-writer-before.json` / `paused-writer-after-activation.json` /
  `paused-writer-replacement.json` — durable writerlease state.
- `old-session-fenced.json` — `EBADF` begin/commit/publish_commit, empty old
  leases, baseline mapping check.
- `meta-*.log`, `data-*.log`, `init.*.log`.

A representative passing evidence root is
`/srv/compactfs-xfs/disk4/mw-direct-pending15-20261209/compactfs-pending-range-3095143617`.
The `-count=3` and race roots are `mw-direct-pending16-20261209` and
`mw-direct-pending17-20261209`. The pending range is exactly three commands
(placement, namespace, writerlease release) at contiguous Authority sequences
starting at the old applied cut + 1. The replacement may append its own
higher-term activation fence, so its `Last/Committed/Applied` are allowed to
advance; the assertion is that no replacement command binds the dropped chunk
hash and the baseline mapping is unchanged.

## Boundary

This is same-host loopback multi-process evidence with a test-owned append relay
and a real `SIGKILL`. It does not qualify cross-host networking, physical power
loss (including storage/controller cache loss), 24-hour retention, production
supervisor/operator choreography, or formal performance. No product wire,
volume format, Sync, RF3, lease/fence or consensus semantics changed; the commit
is test-only.
