# Exact-ELF direct/session 3000-round soak

Date: 2026-12-11

## Identity

- Source checkout at run start: `1f76fdbbd1a1`
  (`feat(cluster): gate production consensus addresses`).
- Product module version recorded inside the ELF:
  `v0.0.0-20261211005523-1f76fdbbd1a1`.
- Product ELF:
  `/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211/compactfs`.
- Product SHA-256:
  `e85036ae5d491df3faae8993a0bdeb83a6515c1d82d818fc2ed6ccfb6c652a63`.
- `elf.sha256` retains the same digest.
- Evidence root:
  `/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211`.
- Soak log SHA-256:
  `d3a446aac4fa81e58f99071e4c40bd83bc5581dd73e46b7c440d5164cd8c538f`.

This run is bound to the exact product ELF and source revision above. It is
not retroactively a qualification of later HEADs.

## Command

```text
CPFS_SUPERVISOR_BINARY=/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211/compactfs
CPFS_SUPERVISOR_BINARY_SHA256=e85036ae5d491df3faae8993a0bdeb83a6515c1d82d818fc2ed6ccfb6c652a63
TMPDIR=/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211/tmp
CGO_ENABLED=1 GOWORK=off go test ./cmd/server \
  -run '^TestMetaSupervisorRealFenceReplacementAndClientReconnect$' \
  -count=3000 -timeout=4h -v
```

The package completed successfully in `7678.222s` (2 h 7 min 58.222 s).

## Result

```text
PASS=3000
FAIL=0
panic/fatal-error/DATA RACE=0
--- PASS: TestMetaSupervisorRealFenceReplacementAndClientReconnect (2.55s)
PASS
ok  github.com/lfhy/compactfs/cmd/server  7678.222s
```

Every iteration used a real `compactfs server supervise` process with owned
Meta and Data children. The fixture requires:

- a backend-visible file confirmed before the supervisor/primary failure;
- SIGKILL of the supervisor and exit of its owned children;
- durable fence/provision promotion;
- no serving from the promoted endpoint before both gates are released;
- client reauthentication;
- byte-identical readback of the pre-failure payload;
- a new write through the replacement;
- durable `AuthEpoch=2` and leader promotion.

The exact product ELF logs were checked before each first child. The soak PID
and all owned product processes exited. No process referring to the evidence
root remained, no mount was retained, and the evidence-root `tmp/` directory
was empty after completion.

## Scope limits

This is a same-host, 2 h 8 min bounded multi-process churn result from source
`1f76fdbb`, not current HEAD. It is not a 24-hour retention proof, cross-host
evidence, physical power-loss evidence, Kubernetes/operator integration or
formal performance qualification. Those remain OPEN.
