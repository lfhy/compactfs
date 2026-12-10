# Direct/session 3000-round real-process soak

Date: 2026-12-11

## Command

The retained soak used the real product supervisor/failover fixture on an
isolated disk4 temporary root:

```bash
root=/srv/compactfs-xfs/disk4/mw-direct-session-churn-3000-20261211
mkdir -p "$root/tmp"
CPFS_SUPERVISOR_BINARY=/root/compactfs/bin/compactfs \
TMPDIR="$root/tmp" \
CGO_ENABLED=1 GOWORK=off \
go test ./cmd/server \
  -run '^TestMetaSupervisorRealFenceReplacementAndClientReconnect$' \
  -count=3000 -timeout=4h \
  > "$root/soak.log" 2>&1
```

The source checkout was at commit
`9b90eb14fc3cc63c7ac57ad2c89d6d1fdaa291a2` when the soak started. The log is:

```text
/srv/compactfs-xfs/disk4/mw-direct-session-churn-3000-20261211/soak.log
52 bytes, mtime 2026-12-11T03:02:21+08:00
```

## Result

```text
ok  github.com/lfhy/compactfs/cmd/server  7436.357s
```

That is 2 h 3 min 56.357 s for 3000 consecutive iterations, with no failing
iteration. The test process and temporary root were already retired when the
result was read.

Each iteration runs the real `compactfs server supervise` lifecycle with owned
product Meta/Data children. It covers:

- a confirmed file before supervisor and primary-authority failure;
- supervisor SIGKILL and owned-child exit;
- durable fence/provision promotion and promotion.json publication;
- refusal to serve from the promoted endpoint before both gates are released;
- existing-client reauthentication after failover;
- byte-identical readback of the pre-failure confirmed payload;
- a new write through the replacement authority; and
- durable `AuthEpoch=2` / leader promotion.

The prior 500-round run at
`/srv/compactfs-xfs/disk4/mw-direct-session-portfix-500-mxgtspoa` established
the non-ephemeral port-claim and keep-alive-disabled fixture fix that this
3000-round run reuses.

## Scope limits

This is a same-host, 2-hour bounded churn result. It is not a 24-hour
retention proof, cross-host evidence, physical power-loss evidence, or formal
performance qualification.

The fixture records the product binary path but did not emit its SHA-256. The
original `/root/compactfs/bin/compactfs` inode was later replaced by a rebuild
from the same source commit, so this record does not claim an exact
soak-start binary hash. Future long soaks should log the stable binary SHA
before starting.
