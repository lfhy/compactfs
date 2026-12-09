# Two-principal membership approval: real four-Meta lifecycle (2026-12-09)

## What ran

`TestMetaHashiCorpMembershipRealProcess` now has an approval-required mode,
selected by `CPFS_META_MEMBERSHIP_APPROVAL=1`. The test starts the real product
ELF as three bootstrap HashiCorp Meta plus a joining `meta-4`, three RF3 Data
processes, and runs the existing dynamic-membership, leader-SIGKILL and
certificate-rotation lifecycle with every membership mutation routed through
two distinct admin principals.

The test adds a second admin identity (`admin-b`) to each Meta config before
startup and writes a matching `admin-b.json`. No product process is given a
shared approval token; each mutation requires:

1. the primary admin's `authority.membership.approve` call (pending), and
2. the second admin's identical call on the same target process (token).

## Covered mutations

- `authority.membership.add` of `meta-4` on the current leader;
- `authority.membership.plan` revision 2 on three survivors;
- `authority.membership.remove` of `meta-3` on the current leader;
- `authority.membership.plan` revisions 3 and 4 on the three survivors;
- `authority.membership.certificate` on each survivor, with the evidence
  digest bound to the exact replacement leaf SHA-256.

The lifecycle still includes the real direct/session fence-and-publish crash,
leader SIGKILL, same-root restart/catch-up, post-remove write/read, certificate
old+new overlap, and new-only leader kill. Approval mode does not bypass any
Raft configuration commit or lease/fence check.

## Evidence

- `-count=3` PASS, package time `28.749s` on isolated disk4 roots.
- Retained single run PASS `8.25s`; artifact root:
  `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-3497624031`
- Product binary SHA-256:
  `2701df251c5d2737a3aba5f63d9279f519b47171e48740f8845ccfee6423a796`

## Scope

This is same-host loopback multi-process evidence. It proves the opt-in
approval gate is consumable through the product RPCs in a real lifecycle; it
does not prove cross-host operation, physical power loss, Kubernetes/operator
choreography, approval aggregation across independent Meta processes, HSM/KMS
policy or remote tamper-evident audit. The approval store remains per process:
plan/certificate approvals must be sent to each node and add/remove approvals
to the current leader, and a restart discards pending/tokens.

