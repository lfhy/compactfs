# HashiCorp production TLS preflight

Date: 2026-12-11

Base: clean `1f76fdbb` (the address-preflight commit).

## Scope

The existing default-off production preflight now validates the local
HashiCorp mutual-TLS identity as well as the deployment addresses:

```text
--consensus-production-preflight
[*.consensus]
production_preflight = true
```

The same `ApplyConsensusOverride` path is shared by `server meta`,
`server supervise-hashicorp` and the raft-backed `auth` command. The gate is
read-only and still runs after the canonical membership-plan/bootstrap check
and before any listener, metadata store, placement store, Authority database or
engine marker is created.

## Fail-closed checks

For an explicitly selected `hashicorp-raft` identity the preflight now also:

- reads the configured CA PEM, local certificate PEM and private-key PEM;
- requires the CA file to contain at least one certificate;
- parses the key pair and the leaf certificate;
- verifies the leaf chains to the configured CA at the current time;
- verifies the leaf's DNS/IP SAN covers `--hashicorp-server-name`;
- requires the leaf to allow both `serverAuth` and `clientAuth`;
- resolves the local voter's pin from the effective membership plan when a
  plan is present, otherwise from the static peer-pin map;
- computes the SHA-256 of the local leaf DER and requires an exact pin match.

A plan is authoritative for pins: a plan without a local pin does not silently
fall back to a static map that the runtime would ignore. The check reports a
labelled error such as `read HashiCorp production CA: ...`, `does not chain`,
`does not cover server name` or `does not match the pinned certificate`.

This is deliberately local-material validation. Peer certificate chains,
remote reachability, firewall policy, quorum placement, certificate rotation
schedules, HSM/KMS ownership and alerting remain runtime or external operator
responsibilities. DNS names are still not resolved.

## Verification

Focused command-layer tests:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server ./cmd/auth \
  -run 'Consensus|ProductionHostPort|ProductionPreflight' -count=1
ok  github.com/lfhy/compactfs/cmd/cluster
ok  github.com/lfhy/compactfs/cmd/server
ok  github.com/lfhy/compactfs/cmd/auth

CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1
ok  github.com/lfhy/compactfs/cmd/cluster 53.113s

CGO_ENABLED=0 GOWORK=off go test ./... -count=1
EXIT=0

CGO_ENABLED=0 GOWORK=off go vet ./...
EXIT=0
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
EXIT=0
```

The positive test generates a real CA and leaf with the expected SAN and pin.
Negative cases cover a wrong pin, a certificate that does not cover the
configured server name, and an expired certificate. Existing address-negative
cases still fail before certificate loading, so they do not need TLS fixtures.

A built product command was also exercised on an isolated disk4 root:

```text
/srv/compactfs-xfs/disk4/mw-preflight-tls-20261211
bin/compactfs server init --meta-server http://192.0.2.10:7443 ...
bin/compactfs server meta ... --consensus-engine hashicorp-raft \
  --hashicorp-bind 192.0.2.10:17410 --hashicorp-advertise 192.0.2.10:17410 \
  --hashicorp-ca-file .../missing-ca.pem ...
  --consensus-production-preflight

validate HashiCorp production consensus: read HashiCorp production CA:
  open .../missing-ca.pem: no such file or directory
EXIT=1
```

No `namespace.db`, `placement.db`, Authority directory or engine marker was
created, and the requested non-loopback listener was never opened. The probe
used a deliberately absent CA path; it proves the product wiring and ordering,
not a working cluster.

## Remaining blockers

The production default remains weighted. This change does not execute a
cross-host cutover, does not integrate Kubernetes/operator or HSM/KMS, does not
qualify remote audit, physical power loss or 24-hour operation, and does not
replace certificate-rotation or expiry-monitoring operations.

