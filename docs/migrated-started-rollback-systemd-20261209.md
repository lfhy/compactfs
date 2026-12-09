# Four-member started-rollback under real systemd units (2026-12-09)

## What changed

`TestMetaMigratedHashiCorpStartedRollbackProcesses` can now run the whole
four-member migrated started-rollback process set as real product ELF
processes under systemd transient units. The lane is selected by the existing
`CPFS_META_SYSTEMD_SUPERVISOR=1` switch plus
`CPFS_META_ROLLOUT_PRODUCT_BINARY`; without the switch the original in-package
helper topology is preserved.

Under the switch, the fixture starts these as `systemd-run --property=Type=exec
--collect` units with `systemctl stop/kill` ownership:

- the three bootstrap Meta, joining `meta-4`, and three RF3 Data processes;
- the four control-only Meta processes opened from the whole-root control
  copies;
- the four full Meta and three RF3 Data processes restarted from the verified
  control roots after `closed`.

`productCommandArgs` translates fixture argv (`meta ...`, `data ...`) to the
product CLI (`server meta ...`); control-only callers already pass the full
product argv. `startMetaRestartProcess` and the first-start process wrapper
carry a systemd branch that records MainPID/ppid/InvocationID evidence in
`systemd-units.log`. Distributed capture quiescence signals the recorded
MainPID directly, so SIGSTOP/SIGCONT still target only this fixture's Data
children.

The lifecycle also rediscovers the current leader immediately before the
operator snapshot. After the owner-drain stage all members are intentionally
inactive and leadership may have moved during the four-member cold restart; the
previous fixture reused the cold-start endpoint. The snapshot itself remains
the real admin RPC.

## Evidence

- `CPFS_META_SYSTEMD_SUPERVISOR=1`, `-count=2` PASS `12.92s / 12.42s`,
  package `25.361s`; roots
  `/srv/compactfs-xfs/disk4/mw-startedrb-sysd-20261209j/meta-first-start-serving-3467590801`
  and `.../meta-first-start-serving-3061477867`.
- Each run records 18 systemd unit starts over 11 unique units (initial
  Meta/Data, control-only, post-closed restart), all with `ppid=1`; zero
  non-reparented entries.
- Retained single systemd run PASS `12.17s`, root
  `/srv/compactfs-xfs/disk4/mw-startedrb-sysd-20261209i/meta-first-start-serving-1490376365`
  (18 starts, 11 units, all `ppid=1`).
- Non-systemd helper lane still PASS `11.29s` after the leader-rediscovery
  change.
- Product binary SHA-256
  `ca48177f1e6a642440dd7bfdd03a046fd21de780decd27931ecd7d5bfe104022`.
- `CGO_ENABLED=0 GOWORK=off go test ./...`, `go vet ./...` and the pure-Go
  trimmed build pass.

## Scope

This is same-host loopback evidence with a real systemd service manager as the
parent/reaper. The two crash windows SIGKILL the product coordinator CLI, not a
Meta/Data process; target stop is the authenticated target-stop RPC. It is not
Kubernetes/operator choreography, cross-host operation, physical power loss,
24-hour retention or formal performance. Approval/audit/certificate rotation
are not composed into this path.

