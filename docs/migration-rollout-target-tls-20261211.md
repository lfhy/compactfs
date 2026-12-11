# Migration rollout target TLS preflight

Date: 2026-12-11

Base: clean `0ad44f60` (`feat(cluster): validate production consensus TLS identity`).

## Scope

`server migration-rollout` already assembles every effective HashiCorp target
member's product config, Authority destination, membership plan and pinned
transport before Stop/Fence/Start or a started-rollback action. It did not prove
that each member's configured leaf chains to its configured CA, covers the
configured TLS server name, or permits both sides of mutual TLS.

This step extracts the local-material checks from the opt-in production TLS
preflight and reuses them in the migration rollout's target-runtime preflight.
The new check runs while the source is still untouched and the target is still
stopped. It cannot close the gap after an operator has already stopped or
fenced the source.

The rollout check now validates, for every effective target member:

- the CA file contains at least one usable root;
- the certificate and private key parse as one key pair;
- the leaf chains to that CA at the current time;
- any intermediates bundled after the leaf in the certificate file are parsed
  and included in chain verification; malformed chain material fails closed;
- the leaf's DNS/IP SAN covers the configured HashiCorp server name;
- the leaf permits both `serverAuth` and `clientAuth`;
- the transport pin authority contains the exact local leaf fingerprint.

The address/loopback policy remains the separate opt-in
`--consensus-production-preflight` gate. Reusing only TLS material validation
here keeps existing same-host product fixtures usable while still rejecting
unplayable certificate material before a source-cutting operation.

## Verification

Focused tests use one real ECDSA CA and per-member CA-signed leaves. Both the
static-pin and live-plan positive forms pass. Negative coverage includes:

- a target config whose server name is absent from the leaf SAN;
- an expired leaf;
- a leaf that permits server authentication but not client authentication;
- a leaf signed by a different CA.

A positive chain test signs the leaf with an intermediate and supplies that
intermediate in the certificate PEM bundle. This exercises the same
`x509.Verify` path used by the preflight; a certificate bundle that cannot be
parsed as a complete chain fails closed.

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster \
  -run '^(TestHashiCorpTargetRuntimePreflightAcceptsExactProductIdentities|TestHashiCorpTargetRuntimePreflightRejectsCertificateMissingServerName|TestHashiCorpTLSIdentityValidatesExpiryUsageAndTrust|TestHashiCorpTargetRuntimePreflightRejectsIdentityDrift)$' \
  -count=1 -v
ok github.com/lfhy/compactfs/cmd/cluster 0.106s
```

The full affected package also passed:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1
ok github.com/lfhy/compactfs/cmd/cluster 48.732s
```

The complete repository gates passed:

```text
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

The wrong-SAN case exercises the rollout integration. The expiry, EKU and
untrusted-CA cases exercise the shared TLS identity helper directly because the
existing transport pin check would reject changed leaf fingerprints before the
new material checks.

## Boundaries

This remains a static, same-host preflight. It does not resolve DNS, connect to
a target, prove quorum placement or cross-host operation, inspect remote peer
certificates, provide HSM/KMS custody, schedule certificate rotation, or
survive physical power loss. Production defaults, Kubernetes/operator
orchestration, cross-host cutover, 24-hour operation and formal performance
remain OPEN.
