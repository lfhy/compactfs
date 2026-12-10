# Direct/session soak binary identity binding — 2026-12-11

## Problem

The 3000-round `TestMetaSupervisorRealFenceReplacementAndClientReconnect` soak
completed in 7436s, but the fixture never emitted the product ELF SHA at start.
The binary was later rebuilt at the same path, so the original result cannot be
bound to an exact executable.

## Change

The supervisor/churn process fixture now computes the product binary SHA-256
before the first child starts and logs:

```text
supervisor product binary path=<abs path> sha256=<64 hex>
```

If `CPFS_SUPERVISOR_BINARY_SHA256` is set, a mismatch fails before any process,
port, or test root is created. A long soak should set this variable from the
same runner-built ELF used for the run.

This is test-only identity binding. It does not alter supervisor ownership,
fence/provision promotion, client reconnect, session/handle/ESTALE behavior,
lease/fence/CAS, RF3, Sync, or any wire/volume format.

## Evidence

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestSupervisorProductBinaryDigestBindsExactSHA$' -count=1 -v
--- PASS: TestSupervisorBinaryDigestBindsExactSHA (0.00s)
PASS
ok  github.com/lfhy/compactfs/cmd/server 0.015s
```

The unit test writes exact file bytes, verifies the 64-hex digest, accepts the
matching required digest, and rejects a mismatched required digest with the
wrong value in the error.

## Boundaries

- The existing 3000-round soak remains honestly unbound to a start-time ELF.
- Future long soaks must set `CPFS_SUPERVISOR_BINARY_SHA256` and retain the
  `-v` log.
- 24h, cross-host, physical power loss, and formal performance remain OPEN.

