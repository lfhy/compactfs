# HashiCorp production address preflight

Date: 2026-12-11

HEAD before this change: `3095d3cb`.

## Scope

This change adds an explicit operator opt-in:

```text
--consensus-production-preflight
[meta.consensus]
production_preflight = true
```

The same shared option is available to `server meta`,
`server supervise-hashicorp`, and the raft-backed `auth` command. The default
remains false, so existing loopback fixtures and the weighted production
default are unchanged.

The check runs in `cmd/cluster.ApplyConsensusOverride` after the effective
cluster identity and membership-plan bootstrap context have been validated,
and before any listener, Authority state, or engine marker is opened. It is
read-only.

## Fail-closed rules

For an explicitly selected `hashicorp-raft` identity, the preflight rejects:

- `MetaServer` and every `MetaServers` entry that is not one concrete
  HTTP(S) `host:port`;
- every weighted consensus endpoint that is not one concrete HTTP(S)
  `host:port`;
- loopback and unspecified hosts, including IPv4-mapped IPv6 loopback;
- multicast and link-local hosts, and scoped addresses with a zone;
- missing, empty, signed, non-decimal, zero, or out-of-range ports;
- malformed DNS names and `localhost`/`*.localhost`;
- each HashiCorp bind, advertise, static bootstrap member, and effective
  membership-plan voter using the same rules.

The plan file is loaded and validated once for both the existing bootstrap gate
and this address gate. A valid static set with a loopback voter in the effective
plan therefore fails closed as well.

DNS names remain symbolic: the preflight deliberately does not resolve them.
Passing it proves only that the configuration names concrete, non-test
listeners and voters. It does **not** prove separate physical machines,
firewall reachability, quorum placement, TLS trust, or a production rollout.

The flag is rejected with a non-HashiCorp engine, so it cannot be mistaken for a
general validation claim over the weighted default.

## Verification

Same-host, pure-Go unit gates:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server ./cmd/auth \
  -run 'Consensus|ProductionHostPort' -count=1
ok github.com/lfhy/compactfs/cmd/cluster
ok github.com/lfhy/compactfs/cmd/server
ok github.com/lfhy/compactfs/cmd/auth

CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1
ok github.com/lfhy/compactfs/cmd/cluster 51.524s

CGO_ENABLED=0 GOWORK=off go test ./... -count=1
PASS

CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
PASS
```

The built product entry point was also exercised directly on an isolated disk4
root:

```text
/srv/compactfs-xfs/disk4/mw-preflight-T9cdbx
bin/compactfs server meta ... --consensus-engine hashicorp-raft \
  --hashicorp-bind 127.0.0.1:17410 ... --consensus-production-preflight

validate HashiCorp production consensus: MetaServer rejects loopback host "127.0.0.1"
EXIT=1
```

The process never created `meta-1/namespace.db`, `placement.db`, or the
Authority directory, and nothing was listening on the requested HTTP port. The
TLS files were dummy paths because the address gate intentionally runs before
certificate loading. This proves the product command wiring and ordering for a
negative configuration; it is not a cluster or network test.

Coverage includes:

- POSIX and Windows-style loopback/unspecified cases (`127.0.0.1`,
  `127.1`, `::1`, `localhost.`, `0.0.0.0`, `::`,
  `::ffff:127.0.0.1`);
- malformed DNS, underscore labels, empty host, non-decimal/signed/zero/out
  of range ports, and invalid IPv6 literals;
- a non-loopback IPv4 address, global IPv6 documentation address, and ordinary DNS
  names;
- an effective membership-plan-added voter that points at loopback;
- disabled-by-default compatibility with the existing loopback override tests.

No Raft record, snapshot, wire message, volume byte, Sync boundary, RF3 copy,
lease, fence, or CAS decision changed.

## Remaining blockers

The production default is still weighted. This flag does not execute a
cross-host cutover, does not provide Kubernetes/operator integration, and does
not qualify HSM/KMS, remote audit, physical power loss, or 24-hour operation.
Those remain OPEN.
