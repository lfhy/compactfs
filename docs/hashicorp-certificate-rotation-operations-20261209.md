# HashiCorp certificate rotation operations — 2026-12-09

Status: scoped PASS. This is a real product-ELF, same-host loopback lifecycle:
four Meta processes (three bootstrap voters plus one AddVoter member), three
RF3 Data processes, one v1→v2 overlap plan, one v2 new-only plan, per-process
admin certificate rotation, a leader `SIGKILL`, and a same-root restart from the
replacement certificate files. It is not cross-host, physical power-loss,
24-hour retention, Kubernetes/operator, dual-control or formal-performance
evidence.

## Implementation

### Authority-local API

`fs/cluster/authority` adds:

```go
func (a *Authority) InstallHashiCorpLocalCertificate(
    ctx context.Context,
    cert tls.Certificate,
    plan hashicorpraft.MembershipPlan,
) (string, error)
```

It calls the existing `Node.InstallLocalCertificate`, which requires the exact
live v2 plan digest, a per-member pin set containing both the running and new
fingerprints, and an atomic local transport swap. The method returns the leaf
fingerprint now used by new server and client handshakes.

`utils/hashicorpraft` also validates that the replacement leaf chains to the
same root CA as peer TLS. A plan pin is an operator assertion; the chain check
prevents installing a pinned but unusable leaf and breaking every later
handshake. `Node.LocalCertificateFingerprint` exposes the active leaf digest
for a post-install proof.

### Admin RPC

The authenticated, admin-only control method is:

```
authority.membership.certificate
```

Request fields:

- `plan`: the exact live version 2 membership plan;
- `certificate_pem`: the replacement certificate chain;
- `private_key_pem`: the replacement private key.

The handler bounds both fields (1 MiB certificate, 256 KiB key), parses them
with `tls.X509KeyPair`, calls the Authority-local API and returns the committed
voter set plus plan revision/digest and `certificate_fingerprint`. The private
key is not written to disk or logs. This method is deliberately **not**
leader-gated: each voter owns its own leaf, and every voter must stage the v2
plan before any AddVoter/RemoveServer operation. It remains authenticated by the
normal admin identity.

### Operator CLI

```bash
compactfs server membership-certificate \
  --cluster-config /path/to/admin.json \
  --server https://meta-1:7410 \
  --certificate /path/to/meta-1-new.pem \
  --private-key /path/to/meta-1-new.key \
  --plan /path/to/membership-plan-r3.json
```

The command is per node and never fans out. It validates that the plan is
version 2 with old+new sets, rejects a private key readable by group or other,
computes the submitted leaf fingerprint and requires the server response to
match it. Operators must run it once per voter.

The server only swaps the in-memory transport leaf. The node's startup files
(`--hashicorp-certificate-file` and `--hashicorp-private-key-file`) must be
replaced atomically on that host after a successful response; otherwise a
restart returns to the old leaf. The real test performs this replacement and
restarts a killed member from the new files.

## Lifecycle exercised

1. Bootstrap three Meta voters with v1 pins; join/AddVoter `meta-4`.
2. Build v1 plan revision 2 for the three survivors and install it online.
3. Build v2 plan revision 3 with an old+new set for each survivor; install it
   on every survivor through `authority.membership.plan`.
4. Rotate each survivor with `server membership-certificate`; assert the
   returned fingerprint equals the new leaf.
5. Atomically replace each process's startup certificate/key files; write and
   read a 32 KiB object.
6. Build v2 plan revision 4 with only the new fingerprints; install it on all
   survivors.
7. `SIGKILL` the current leader, require a replacement leader, commit a new
   object and read it back.
8. Restart the killed member with plan revision 4 and its replacement startup
   files; require catch-up and a final committed configuration of three voters.

## Test result

Product binary:

```
sha256 26757dce3ce884b05376488b147b90499d0758bb505ce2c0fedb5df967a731de
```

Command:

```bash
ROOT=/srv/compactfs-xfs/disk4/certops-20261209
TMPDIR="$ROOT/tmp" \
COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_MEMBERSHIP_WORK_ROOT="$ROOT/runs" \
CPFS_META_HASHICORP_MEMBERSHIP_KEEP=1 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpMembershipRealProcess$' -count=2 -timeout 20m -v
```

Result: `PASS` twice, `8.53s` and `9.81s`; package total `18.363s`. Evidence:

- log: `/srv/compactfs-xfs/disk4/certops-20261209/process-count2.log`
- run roots:
  - `/srv/compactfs-xfs/disk4/certops-20261209/runs/compactfs-hashicorp-membership-2974485912`
  - `/srv/compactfs-xfs/disk4/certops-20261209/runs/compactfs-hashicorp-membership-4142035852`

Each run includes `certificate-rotation/old-new.json`, `membership-plan-r3.json`,
`membership-plan-r4.json`, per-node CLI logs, all Meta/Data process logs, and the
post-rotation write/read plus leader-kill/restart assertions.

Focused unit tests:

- `TestMetaAuthorityCertificateHandlerRejectsNonAdminAndInvalidMaterial`
- `TestReadMembershipCertificateMaterialRequiresPrivateKeyMode`
- `TestMembershipPlanCommandPublishesRevisionChain`
- `TestNodeInstallLocalCertificateErrorClassification`
- `TestNodeInstallLocalCertificateRejectsUntrustedPinnedLeaf`
- `TestHashicorpRaftCertificateRotationInProcess`

## Remaining OPEN

- Cross-host network, physical power loss, 24-hour retention and production
  supervisor/operator orchestration.
- CA/root rotation, HSM/remote signer, key custody and dual-control approval.
- Automatic replacement of startup files; the current operator step is manual
  and explicitly tested on the same host.
- Formal performance impact of rotation and handshake re-establishment.

