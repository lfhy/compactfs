# HashiCorp serving drain under real systemd supervision

Date: 2026-12-09
Scope: same-host, real systemd transient units around the real product ELF
Status: scoped PASS for the external-supervisor lifecycle; production
dual-control approval/audit, Kubernetes/operator choreography, cross-host and
power loss remain OPEN.

## What changed

`cmd/server/meta_external_supervisor_process_test.go` previously owned each
product child through `os/exec` inside a test-only helper process. That proved
that the test body was not the direct parent, but it was still not a real
service supervisor.

The helper now has an explicit systemd mode selected by
`CPFS_META_SYSTEMD_SUPERVISOR=1`. In that mode it launches every Meta and Data
member with `systemd-run` as a transient service:

- `--property=Type=exec`, `--collect`, fixed `WorkingDirectory`, append-only
  stdout/stderr log files, `TimeoutStopSec=10`;
- a per-run unit name `cpfs-mw-<helper-pid>-<member>`;
- `systemctl show -p MainPID --value` for ownership, and a hard assertion that
  the service main PID is reparented to PID 1 (`ppid=1`) before the test accepts
  the process;
- `systemctl kill --signal=KILL` for the SIGKILL step and `systemctl stop` for
  graceful shutdown;
- one evidence line per unit in `<test-root>/systemd-units.log` with unit name,
  MainPID, ppid and the systemd invocation ID.

The test-side address reservation was also made collision-free inside one test:
previously `net.Listen("127.0.0.1:0")` + `Close()` could return the same port
twice, which the slower systemd startup exposed as a real `bind: address
already in use` failure. This is test infrastructure only.

Production code, wire messages, on-disk formats, RF3, leases, fences, CAS and
Sync boundaries are unchanged.

## Evidence

Command (from `/root/compactfs`):

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
mkdir -p /srv/compactfs-xfs/disk4/mw-hashicorp-systemd-20261209d
COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_SYSTEMD_SUPERVISOR=1 \
CPFS_META_HASHICORP_DRAIN_KEEP=1 \
CPFS_META_HASHICORP_DRAIN_WORK_ROOT=/srv/compactfs-xfs/disk4/mw-hashicorp-systemd-20261209d \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' \
  -count=3 -v -timeout 15m
```

Result: `PASS` 6.87s / 7.68s / 5.86s, package `ok ... 20.420s`.
Evidence root:
`/srv/compactfs-xfs/disk4/mw-hashicorp-systemd-20261209d/`.

The three runs exercised both legal election outcomes:

- run 1: follower `meta-3` forwarded begin to leader `meta-2`; after the leader
  SIGKILL, `meta-3` became term-3 replacement; the same-root restarted `meta-2`
  caught up `last=12/applied=12`, then applied the replacement entry to
  `22/22`; a second SIGKILL elected the drained `meta-2` at term 4; it stayed
  `503 Meta Files service is not published` until the exact End reactivated it
  and served the new write plus baseline/rejoin reads.
- run 2: leader `meta-3` was drained; replacement `meta-2`; the restarted
  member caught up; a standby won term 4; the exact End through the undrained
  leader cleared the drained follower's applied record and served the writes.
- run 3: leader `meta-2` was drained and later self-elected at term 4; exact
  End through the drained leader reactivated it and served new + baseline data.

Each run created seven transient units: three Meta, three Data and one
same-root restarted Meta. `systemd-units.log` records `ppid=1`, for example:

```text
2026-12-09T10:09:17.264866991Z unit=cpfs-mw-3456026-meta-1 main_pid=3456237 ppid=1 invocation=dc33b89ab1f4428ea5729ae0113cb141
2026-12-09T10:09:17.484918727Z unit=cpfs-mw-3456026-data-1 main_pid=3456346 ppid=1 invocation=68513eef54134346843ca3adc7f3fb24
2026-12-09T10:09:20.998793796Z unit=cpfs-mw-3456026-meta-2-restarted main_pid=3456694 ppid=1 invocation=1b034605d9a34cd596eee967f112cacc
```

This proves the process lifecycle was owned by the host's real systemd service
manager, not by the Go test process or its `os/exec` helper.

## What this closes and what it does not

Closed scoped:

- HashiCorp serving-drain lifecycle under a real external service supervisor
  (systemd transient units) rather than a test-owned child-process helper;
- leader SIGKILL, same-root restart with a provable Raft catch-up, replacement
  leader, second SIGKILL, exact End and reactivation all under that supervisor;
- per-unit ownership evidence with `ppid=1` and invocation IDs.

Still OPEN, and not implied by this record:

- production dual-control approval and audit trail;
- Kubernetes/operator/Nomad choreography and multi-host systemd placement;
- certificate hot rotation;
- cross-host networking, physical power loss and 24h retention;
- formal performance qualification.

Same-host loopback and same-host systemd are not cross-host or power-loss
evidence. A transient unit is a real service supervisor, but it is not a
production deployment topology.

