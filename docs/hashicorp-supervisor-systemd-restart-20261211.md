# Systemd restart of the HashiCorp Meta supervisor

Date: 2026-12-11
Status: same-host systemd scoped PASS; Kubernetes/operator, cross-host and power-loss qualification remain OPEN

## Scope

The product supervisor owns exactly one HashiCorp Meta child but cannot restart
itself after a host-level SIGKILL. This step places the supervisor in a real
transient systemd service with `Restart=on-failure` and `RestartSec=500ms`. The
service manager, not the product, is responsible for restarting the supervisor.
The new supervisor then starts a fresh owned child with the same Meta identity.

The test does not signal a discovered PID and does not let systemd restart the
Meta child directly. `MainPID` is the product supervisor; the child remains its
private owned process with Linux parent-death behavior.

## Real process evidence

Test: `TestMetaHashiCorpSupervisorSystemdRestartRealProcess` in
`cmd/server/hashicorp_supervisor_systemd_process_linux_test.go`.
Gate: `COMPACTFS_META_HASHICORP_SYSTEMD_RESTART_PROCESS=1` and
`CPFS_META_RESTART_BINARY=<built compactfs>` as root.

Product ELF SHA-256:
`d6a012dbe1230b74d28ddb6ce310add900bed6ac66d732b99b72f85c7c264029`
(clean HEAD `73d2d7b1`).

Retained run
`/srv/compactfs-xfs/disk4/compactfs-hashicorp-systemd-restart-112266046`:

- PASS `4.27s`.
- Unit `cpfs-mw-1125826-meta-systemd-supervisor`
  (`Restart=on-failure`, `RestartUSec=500ms`).
- Initial MainPID `1125888`, invocation
  `3c4d6c0952b743e4a6fea4dfdf7db8c4`, child `1125921`, `NRestarts=0`.
- SIGKILL of MainPID `1125888` caused systemd to start MainPID `1126089`,
  invocation `35fd1096e99c4ef09533842c7019b952`, `NRestarts=1`.
- The new supervisor started child `1126121`; both MainPIDs were reparented to
  init (`ppid=1`), and `systemd-units.log` records both invocations.
- The pre-kill 64 KiB file was read back byte-for-byte and a new 32 KiB file
  was committed and read through a fresh client.
- `systemctl stop` made the unit inactive; the child and all Meta, HashiCorp
  and Data listen ports were released.

`-count=3`: PASS `14.179s`. Focused `CGO_ENABLED=1` race run: PASS `5.430s`.
The existing HashiCorp serving-drain lifecycle still passes under unmodified
transient systemd units (`7.01s`), showing the new optional unit properties do
not change the default ownership fixture.

## Evidence boundary

This is a real systemd service manager on one host, not a Kubernetes
controller, a production operator, cross-host quorum loss, physical power loss,
a 24-hour soak or a formal performance result. The product still does not
restart itself; the unit's `Restart=on-failure` policy does.

