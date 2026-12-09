# Meta membership two-principal approval (2026-12-09)

## Scope

This change adds an opt-in, per-process two-principal approval gate around the
HashiCorp Authority membership mutations:

- `authority.membership.plan`
- `authority.membership.certificate`
- `authority.membership.add`
- `authority.membership.remove`

It is selected only by `server meta --membership-approval=required`
(`meta.membership.approval`). The default remains `off` so existing operator
automation and regression lanes keep their exact behavior.

## Binding and lifecycle

Both principals must repeat the exact operation tuple:

| Action | Plan digest | Target | Evidence digest |
| --- | --- | --- | --- |
| `plan` | exact `MembershipPlan.Digest` | empty | empty |
| `certificate` | exact v2 plan digest | empty | SHA-256 of the submitted leaf DER |
| `add` | empty | `id@address` | empty |
| `remove` | empty | member id | empty |

The first `authority.membership.approve` from an admin principal records a
pending entry and returns `{"pending": true}`. The same principal cannot complete
its own approval. A second, distinct admin principal repeats the same tuple and
receives a random token; the token is bound to the tuple and is consumed exactly
once, immediately before the mutation. A mismatched consume leaves the token
intact; an unknown or already-used token fails closed. Pending and token counts
are bounded at 1,024 each.

The store is in-memory and per process. A restart discards pending entries and
issued tokens; operators must re-approve. This is deliberate fail-closed
behavior, not a TTL-based consistency claim. `plan` and `certificate` are
node-local operations, so each Meta process needs its own approval. `add` and
`remove` are leader-gated by the existing RPC router, so their approval must be
sent to the process that will execute the mutation (the current leader).

## CLI

```bash
# First principal
cpfs server membership-approve \
  --cluster-config /etc/compactfs/admin.json \
  --server https://meta-1:9443 --action plan --plan-digest <sha256>

# Second principal, same tuple, prints the token once
cpfs server membership-approve \
  --cluster-config /etc/compactfs/admin-b.json \
  --server https://meta-1:9443 --action plan --plan-digest <sha256>

# Certificate mutation consumes its token
cpfs server membership-certificate ... --approval-token <token>
```

`plan`/`add`/`remove` mutations are currently exercised through the admin RPC
in process tests; the certificate CLI carries `--approval-token` because it is
the only membership mutation with a dedicated product CLI.

## Verification

Focused normal and race tests cover:

- first approval is pending; same-principal completion is rejected;
- a distinct second principal creates a token;
- exact consume succeeds once; mismatch does not burn the token; reuse fails;
- mutation requests without a token are refused before any Authority access;
- non-admin approval is refused; approval mode parsing rejects unknown values;
- plan/certificate digest, target and evidence binding shapes.

This is a local operator gate, not distributed dual-control consensus and not an
HSM/KMS policy. It does not aggregate approvals across processes, does not
replace Raft configuration-log authorization, and does not provide remote
tamper-evident audit shipping. A Kubernetes/operator workflow, CA/HSM policy,
cross-host and physical power-loss drills remain OPEN.

