# Membership approval token across a real leader change (2026-12-09)

## What changed

`TestMetaAuthorityApprovalTokenIsProcessLocal` pins the store-level contract: a
token completed by two principals in one `metaAuthorityApprovalStore` is
rejected with `membership approval token is unknown or already used` by a
freshly constructed store, even though the token bytes remain well formed.

`TestMetaHashiCorpMembershipRealProcess` extends the existing four-Meta /
three-RF3-Data product lifecycle under `CPFS_META_MEMBERSHIP_APPROVAL=1`:

1. Before the leader kill it builds plan revision 2 (remove `meta-3`) into a
   separate file and obtains a real two-principal token from the current
   leader for that exact plan digest.
2. It SIGKILLs the leader and waits for the replacement. The replacement must
   reject the old token with `unknown or already used`; a follow-up
   `authority.membership.config` read must still report plan revision 1, so
   the refused call never reached the Authority.
3. The killed process restarts on the same root and catches up. The identical
   old token must also fail on that restarted process.
4. The lifecycle then installs revision 2 through fresh approvals, removes
   `meta-3`, kills the next leader, rotates certificates on revision 3/4 and
   performs the existing direct/session fence assertions. Keeping revision 1
   at the bootstrap plan path also avoids presenting a narrower successor plan
   to a pre-successor restart.

The fixture previously reused the single bootstrap plan file for revision 2.
That made a post-revision-2 restart present the wrong caller plan and exit
with `membership plan rejected: caller plan does not match
membership-plan.json`. The restart now explicitly passes the installed
revision file; this was a test-fixture defect, not a product acceptance.

## Evidence

- Unit: `CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run
  'TestMetaAuthorityApproval' -count=1` PASS.
- Real process `-count=3` PASS `11.69s / 9.12s / 11.98s`, package
  `32.803s`, product binary SHA-256
  `ca48177f1e6a642440dd7bfdd03a046fd21de780decd27931ecd7d5bfe104022`.
- Retained single run PASS `8.83s` with both rejection log lines; artifact
  root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-2427334315`.
- `CGO_ENABLED=0 GOWORK=off go test ./...`, `go vet ./...` and the pure-Go
  trimmed build pass.

## Scope

This proves fail-closed behavior for an approval token issued by an old leader
and for the same process after restart. The approval store remains process
local by design: there is no replicated token, distributed dual control,
HSM/KMS-backed signing, remote tamper-evident audit, Kubernetes/operator
choreography, cross-host execution or physical power-loss qualification.
Same-host loopback only.

