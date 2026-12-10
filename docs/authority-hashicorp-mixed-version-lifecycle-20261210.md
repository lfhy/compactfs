# HashiCorp serving-drain mixed-version lifecycle (2026-12-10)

## Scope

This is the real-product-process gate for the serving-drain v2 capability and
exact-End replay history changes. It runs three HashiCorp Meta voters and three
RF3 Data processes on the same host loopback. It proves rolling upgrade and
downgrade refusal plus the complete serving-leader drain/failover/End lifecycle.
It does not qualify cross-host operation, physical power loss, an external
production operator, 24-hour retention or formal performance.

The old pre-capability product ELF is
`/srv/compactfs-xfs/disk4/hc-mixed-old-20261210.n6kPSY/compactfs-764cf4d4`,
SHA-256 `43ff0f900bd400654f77ce278644b01d498bfc42953b288e257cd46ff6edc25e`.
The current binary is `/root/compactfs/bin/compactfs`, SHA-256
`92f777f213d7b70941457bfac2d68b46395bff84c36499938aac59ee59cdb067`.
Both were executed as real product processes on disk4.

## Lifecycle under test

The opt-in test
`TestMetaHashiCorpServingDrainExternalProcessLifecycle` now performs:

1. Replace one current voter with the old pre-gate ELF on its existing durable
   root. A current leader must reject v2 begin before proposal with
   `serving-drain-v2 capability gate`; every member's
   `last/committed/applied` cut and active-drain set must remain unchanged.
2. Replace that voter with the current ELF on the same root, wait for its exact
   applied catch-up, then run begin and exact End. Replace a second voter with
   the old ELF, repeat the fail-closed refusal, and restore the current ELF.
3. Run the normal leader drain through the real Files quiesce proof, SIGKILL
   the serving leader, elect a replacement, restart the old member from the
   same root, commit a new journal entry, SIGKILL the replacement, and accept
   either legal remaining survivor as the new leader.
4. Restart the deliberately killed replacement on its existing root and wait
   for it to bind to the current leader before exact End. The all-voter v2
   capability contract is intentionally not relaxed.
5. Clear the exact drain, read baseline and rejoin data, write new data, and
   read everything back through the resulting serving leader.

## Observed results

Final command:

```bash
COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_OLD_BINARY=/srv/compactfs-xfs/disk4/hc-mixed-old-20261210.n6kPSY/compactfs-764cf4d4 \
CPFS_META_HASHICORP_DRAIN_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CPFS_META_HASHICORP_DRAIN_KEEP=1 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' \
  -count=3 -timeout=15m -v
```

Result: 3/3 PASS, package `22.181s`; individual cases `6.93s`, `7.66s` and
`7.58s` depending on which survivor won. Retained roots:

```text
/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-4287536726
/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-232751036
/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-1211004347
```

A focused race run of the parent test harness also passed in `7.858s`
(retained root `.../compactfs-hashicorp-drain-processes-372741323`). The real
product child ELFs are normal pure-Go binaries and are not race-instrumented;
this result covers the test harness only.

After the two code/test commits, a clean rebuild at HEAD produced current ELF
SHA-256 `f14a2d86b7121b443543736f641359e6347574b2a27f03317f2c6b1e134a5685`.
A final `-count=1` run passed in `7.86s` with both mixed-version transitions,
the complete failover/End path and readback; retained root
`/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-3800613335`.

Both election outcomes occurred. One run elected the drained member itself;
the other two elected the undrained standby. In every run the old/current
capability flips were refused and recovered, the former FSM replay poison did
not recur, exact End cleared the record, and the elected serving leader read
the pre-drain and rejoin payloads and a new write.

## Retained failures and sequencing lessons

The first fixed-binary run after the end-history repair reached the former
poison point and then failed exact End because the test had not restarted the
deliberately killed replacement. The all-voter gate correctly refused to
propose. This is not a product regression.

A later retained run at
`/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-2281417241`
received transport EOF on the separate exact-End RPC. The fixture had accepted
any 503 from `/healthz`, but a 503 caused by the applied drain gate still means
the published Files generation exists. The retirement loop could then close
the Files-owned control server while End was in flight. The final fixture waits
for the specific body `Meta Files service is not published` before End. This
is an operator-visible sequencing boundary: a begin acknowledgement can precede
local generation retirement, and the immediate subsequent End is not reliable
until retirement is complete. The failure is retained and is not counted as a
PASS.

## Format and boundary

The end-history repair adds only content-addressed keys in the Authority drain
bucket. Public drain records, Raft command bytes, snapshots, wire, Sync/RF3,
Lease/Fencing/CAS and volume format are unchanged. The process fixture changes
are test-only.

Same-host loopback/mTLS and real process SIGKILL only. Cross-host, physical
power loss, production supervisor, 24-hour retention and formal performance
remain OPEN. Production Meta/Auth defaults remain weighted; HashiCorp requires
the explicit rollout contract.
