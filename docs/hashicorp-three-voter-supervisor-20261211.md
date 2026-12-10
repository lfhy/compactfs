# Three-voter HashiCorp Meta supervision

Date: 2026-12-11
Status: same-host scoped PASS; cross-host, external service-manager and power-loss qualification remain OPEN

## What this step adds

This step puts all three HashiCorp Meta voters of a real RF3 Data cluster under
the production `compactfs server supervise-hashicorp` wrapper. Each supervisor
owns exactly one Meta child; no test or supervisor starts an unowned process or
adopts a PID discovered through `/proc`.

The drill deliberately configures a five-second restart backoff (base and cap).
After the current leader's child is SIGKILLed, that delay keeps the old member
down long enough for the two survivor voters to elect a new leader. The delay is
an explicit operator policy, not a consensus mechanism: the supervisor still
only restarts the same identity and never votes, transfers leadership, changes
membership or fences a writer.

## Real process evidence

Test: `TestMetaHashiCorpThreeVoterSupervisorRealProcess` in
`cmd/server/hashicorp_voter_supervisor_process_linux_test.go`.
It is opt-in through `COMPACTFS_META_HASHICORP_VOTER_SUPERVISOR_PROCESS=1` and
`CPFS_META_RESTART_BINARY=<built compactfs>`.

Product ELF SHA-256:
`5740c6e875554a0bdd246ad25a855987ddd2c37f64efb891372b810ce86f2b15`.

Each iteration:

1. Starts three supervised HashiCorp Meta processes plus three RF3 Data
   processes on isolated `/srv/compactfs-xfs/disk4` storage.
2. Waits for a single active/ready leader, requires every supervisor to own
   exactly one child, writes and backend-syncs a 32 KiB baseline file.
3. SIGKILLs the leader's owned child, then waits for the two survivors to elect
   a new leader while the five-second backoff holds the old member down.
4. Waits for the same supervisor to start a replacement child with the same
   `meta-N` identity, and requires that child to rejoin as a follower whose
   leader binding and applied index match the new leader.
5. Reads the pre-kill baseline bytes through a fresh client, commits and reads
   a new 32 KiB file, and requires the restarted follower to apply that write.
6. Verifies the supervisor log contains `attempt=1`, the child exit and
   `attempt=2`, then SIGTERMs every data process and supervisor and proves all
   HTTP and HashiCorp listen addresses are released.

Retained run, root
`/srv/compactfs-xfs/disk4/compactfs-hashicorp-voter-supervisor-3877278603`:

- PASS `8.64s`.
- Initial leader `meta-1`, term `2`, applied `6`.
- Supervised children: `meta-1` = `1089331`, `meta-2` = `1089335`,
  `meta-3` = `1089338`.
- Killed `meta-1` child `1089331`; survivor `meta-2` was elected at term `3`.
- Supervisor restarted child `1089993`; it rejoined as
  `node=meta-1 role=follower term=3 applied=12 leader=meta-2`.
- The retained supervisor log records the SIGKILL exit after `1.601s`, then
  `started attempt=2 child_pid=1089993`; there is no `attempt=3`.
- Baseline readback and the new 32 KiB write/readback passed; the restarted
  follower applied the post-failover write before shutdown.

Repeated `-count=3`: PASS `27.734s`. The elected survivor varied across runs
(`meta-2` then `meta-1`, `meta-2` then `meta-3`), as expected for a real
election. Focused `CGO_ENABLED=1` race run: PASS `8.209s`.

## Clean-HEAD revalidation

After commit `1a5d78bf`, a fresh default build produced ELF SHA-256
`d6a012dbe1230b74d28ddb6ce310add900bed6ac66d732b99b72f85c7c264029` and the
retained gate passed again in `9.67s` at
`/srv/compactfs-xfs/disk4/compactfs-hashicorp-voter-supervisor-1856227855`.
The leader was again `meta-1` (term 2, applied 6); its child `1102891` was
killed, survivor `meta-2` was elected at term 3, and supervisor replacement
`1103122` rejoined as `role=follower term=3 applied=12 leader=meta-2`. The
baseline readback, new 32 KiB write, follower apply and all-port release checks
passed.

## Evidence boundary

This is same-host loopback with three real product processes per role, real
mTLS, real process ownership and SIGKILL. It is not a cross-physical-host
result, physical power-loss test, 24-hour soak, external systemd/Kubernetes
operator test, HSM/KMS test or formal performance result. The production
default consensus engine remains `weighted-raft`; this step does not flip it.

