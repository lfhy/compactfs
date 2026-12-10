# Direct/session soak port and probe lifecycle

Date: 2026-12-10
Scope: test fixture reliability for a same-host real-process soak

## Failure

A prior `-count=2500` direct/session soak ran for about three hours, then
failed in fixture setup. One supervisor child saw
`bind: address already in use`; a provision script saw `signal: killed`; and
the final attempt blocked in `net.Listen` inside `backupFreeAddress`.

The port probe used `127.0.0.1:0`, closed the listener, and handed the address
to a child. Linux may reuse that ephemeral address for an unrelated outbound
connection between the close and the child bind. The same defect later appeared
in the HashiCorp retained lane at port `37491`.

## Change

- Address allocation now scans the owned `20000..29999` range below the Linux
  ephemeral range, holds a test-level claim, disables multipath TCP for the
  probe, and releases the claim only after the owned service cleanups have run.
- Readiness probes use a bounded client with keep-alive disabled so a probe
  cannot retain or race a transient connection during repeated process-lane
  setup and teardown.
- A focused test proves 64 adjacent allocations are unique, inside the owned
  range, and bindable.

This is test infrastructure only. It does not add a distributed lock, change
the product listener, or weaken any Meta/Data durability boundary.

## Evidence

The bounded 500-round soak:

```bash
mkdir -p /srv/compactfs-xfs/disk4/mw-direct-session-portfix-500-mxgtspoa/tmp
CPFS_SUPERVISOR_BINARY=/root/compactfs/bin/compactfs \
TMPDIR=/srv/compactfs-xfs/disk4/mw-direct-session-portfix-500-mxgtspoa/tmp \
CGO_ENABLED=1 GOWORK=off \
go test ./cmd/server \
  -run '^TestMetaSupervisorRealFenceReplacementAndClientReconnect$' \
  -count=500 -timeout=45m \
  > /srv/compactfs-xfs/disk4/mw-direct-session-portfix-500-mxgtspoa/soak.log
```

Result: `ok github.com/lfhy/compactfs/cmd/server 1245.572s`.
The log is retained under the evidence directory above. A same-binary focused
recheck after the product rebuild (`-count=3`) passed in 7.451 s.

This 500-round same-host result is a bounded fixture/stability check. It is not
a 24 h retention proof, a cross-host result, a physical power-loss result, or a
formal performance qualification.

## Follow-up

Run a current-binary focused pass, then use bounded 2-4 h churn as the next
independent gate only after recording process/port cleanup. Do not turn this
soak into a 24 h or production claim.
