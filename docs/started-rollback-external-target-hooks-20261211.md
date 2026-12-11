# Started-rollback external Cancel/Wait target lifecycle

Date: 2026-12-11

## Scope

This closes the test-only gap where the full started-rollback lifecycle used
`/usr/bin/sleep` as its Cancel and Wait commands. A timer proved that the
product invoked a subprocess, but not that the command observed the owned
Meta/Data target it was bound to.

The fixture now supplies an external Go test helper for each target's
`CancelCommand` and `WaitCommand`. The command carries the target PID and
`/proc/<pid>/stat` start time. Cancel verifies that exact process or its clean
target-owned stopped marker. Wait requires the exact process identity to
leave `/proc` (including zombie state), then requires the exact
`hashicorp-target-stop-stopped.json` bytes, a `returned` status, exit code 0
and no Run error. Only after those observations may the test helper sleep for
the old five-second pre-proof crash window.

Evidence is appended per member with hook PID/start time, target PID/start
time, alive/exited observation, marker presence/exit status and marker
SHA-256. The full lifecycle verifies that every wait observed the clean
exit/marker bytes, that the victim's already-stopped recovery does not rerun
its hooks, and that every helper process has exited before recording the
result. A duplicate victim cancel after the target had stopped is also
executed and required to remain idempotent.

The test also covers a nonzero wait result against a clean stopped marker and
requires fail-closed behavior with no completion publication.

No product RPC, Authority/FSM format, checkpoint, lease, fence, CAS, Sync,
RF3, routing or volume format changed. The product ELF was built from clean
base `9fdc6d8b57520903ffab6867bae2ef3aa01b3952`:

```text
/srv/compactfs-xfs/disk2/mw-head-9fdc6d8b-hook/compactfs
sha256 e1f3c4abbba9337c6312f92fb6fef65c6e1e12894373476c05da30a162568241
```

## Results

Normal helper-process lane, `-count=2`:

```text
root  /srv/compactfs-xfs/disk4/mw-started-hook-c2-xkwfEB
log   .../go-test.log
sha256 a72eace3eaa1611488bdb6950f19cb247c18505283f9a3356d7a057906bef347
PASS  20.60 s / 20.54 s; package 41.163 s
```

Real systemd target/hook lane, `-count=1`:

```text
root  /srv/compactfs-xfs/disk4/mw-started-hook-sysd2-vHEvur
log   .../go-test.log
sha256 d7fbf6d9e28c67fb378e3c6d602edf49f8c5849bbd769501ff788b25de91c530
PASS  23.18 s; package 23.198 s
```

The first systemd attempt exposed an additional fixture gap: two nodes
restarted by the existing failover section still used the in-package helper.
Those restart sites now call the same runtime-process selector, and the clean
rerun produced 18/18 systemd unit starts with `MainPID` reparented to PID 1
and distinct invocation IDs. The three stopped target PIDs in the hook
evidence exactly match the recorded Meta unit MainPIDs.

Started-rollback through reverse weighted serving, `-count=1`:

```text
root  /srv/compactfs-xfs/disk4/mw-started-hook-reverse-qTgZFR
log   .../go-test.log
sha256 03d6607de29a276518c56d0ffa9e208ef5c9ff28745fd992eebada6299c472ee
PASS  24.76 s; package 24.778 s
```

Focused race with reverse, `-count=1`:

```text
root  /srv/compactfs-xfs/disk4/mw-started-hook-race-JJYpIZ
log   .../go-test-race.log
sha256 88ed700783abd527ed1b35d19869ee12fadfaaa49a27996b5c3cbd891661e18c
PASS  47.83 s; package 48.899 s
```

In the race run all three Cancel helpers directly observed the target still
alive while the target-owned marker had already been published. Every Wait
then observed the same target identity exit and the exact clean marker bytes.
In the normal/systemd runs the target could exit before Cancel began; the
helper accepted that state only because the same marker was present.

All runs completed real target-stop RPCs, two coordinator SIGKILL windows,
offline proof recovery, control copies, control-only quarantine/End and
post-closed read/write/fence-clear checks. The reverse runs also restored
weighted serving, read the retained files, wrote a new file and survived a
leader SIGKILL.

## Boundaries

This is same-host loopback multi-process evidence. The systemd run uses real
transient units and PID-1 reparenting, but it is not Kubernetes/operator,
cross-physical-host, physical power loss, torn write, 24-hour retention or
formal performance evidence. The product production default remains
`weighted-raft`; HashiCorp remains explicit opt-in.
