# External Auth batch grant issuance

Raft Meta now requests its three independently scoped RF3 transfer credentials
with one `token.issue.batch` RPC. Previously those three scalar RPCs each ran
two Auth gates, one in dispatch and one in public `Issue`. The new RPC runs one
fresh Auth gate, captures one immutable catalog snapshot, reauthorizes the Meta
caller from that snapshot and authorizes every grant from the same snapshot.
Meta still holds its own fresh Authority view across the Auth call.

`auth.IssueBatchRequest` contains one origin principal/AK, ordered `Grants` and
the exact epoch/incarnation. `Server.IssueBatch` and `Client.IssueBatch` expose
the same operation; batches require 1–16 grants. The public server method runs
its own gate once; dispatch uses its already gated snapshot directly. The
existing `Issue` and `token.issue` APIs retain their scalar behavior.

Each grant retains its target/incarnation/namespace/object/plan/upload/attempt
scope, object count, token size and lifetime limits. Origin activity, namespace
availability, reader/writer policy, identity expiry clamp and v3 origin AK /
credential revision checks run for every item. Any item failure, cancellation,
closed service or wrong response count returns no credentials. Signing has no
persistent mutation, but neither client nor Meta automatically retries a failed
batch or falls back to scalar/local signing.

This adds an Auth RPC method without changing token, file protocol or volume
formats. Upgrade Auth before Meta: an old Meta continues using `token.issue`
against new Auth. A new Raft Meta against old Auth fails closed when the latter
rejects the unknown method; there is no negotiated fallback. Paired/eventual
Meta retain the scalar route. FUSE, Afero and NBD remote writes share the same
Raft Meta direct path. No new flag or TOML option is needed.

## Real-process diagnostic

Two interleaved pairs used `base1 → candidate1 → base2 → candidate2`. Base was
built from a `git archive 3a7a1dc` source snapshot; candidate adds the production
patch bound below. Each fresh loopback cluster has three weighted Meta voters,
three independent Local RF3 Data processes, one external Auth and one Gateway.
The Auth process is a single voter: this does not measure three-node Auth quorum
latency. The SDK workload traverses Gateway, uses bbolt namespace, raw codec,
1 MiB chunks, no read cache/writeback, and backend synchronization. At c=1 and
c=8 it creates 400 fresh files each, writes 256 bytes, calls `Sync(true)` and
closes the file inside the measured operation.

| Run | c=1 wall seconds | c=1 P50 µs | c=8 wall seconds | c=8 P50 µs |
|---|---:|---:|---:|---:|
| base1 | 5.771092 | 14253 | 4.864788 | 86397 |
| candidate1 | 5.571025 | 13431 | 4.570040 | 81414 |
| base2 | 5.871178 | 14253 | 4.870500 | 86397 |
| candidate2 | 5.620990 | 13699 | 4.633447 | 81414 |

The two-run median wall reduction is 3.87% at c=1 and 5.46% at c=8, relative to
the immediately preceding Meta batch change. No confidence interval or formal
old/current performance qualification follows. Each run reports 800 successes,
zero failures and no owned processes remaining. Each stage separately compares
the new 800 descriptor/payload paths and their raw SHA-256 across three Data
roots; SDK full readback samples cover 10 files at c=1 and 16 at c=8. This is
content correlation, not a per-success receipt transcript. The five Authority
application commands per small write, their durability barriers, RF3 receipts,
lease/fencing and final mapping checks remain.

All artifacts are retained in
`/srv/compactfs-xfs/disk4/cpfs-auth-batch-ab-20261126.zNcuS0/`, including the
base source archive extraction, actual wrapper, patch and four raw reports.
`diagnostic-manifest.json` binds report/summary sizes and hashes; its SHA-256 is
`eac98d48bf07382a8cd4c4a9650fc9723dbb04af7c51d7e067fec5c3703472bd`.

| Artifact | SHA-256 |
|---|---|
| base binary | `3a56d80102d043cceb62746b97581c91c8b578a37992cccb08ad92bc3ee7008a` |
| candidate binary | `c6cbf79f35e8a464eacb00d149a13d4058525892a44f27fc4341561e1faaf19f` |
| candidate-production.patch | `f5f488f9240e306f4e7169876da29ecb5f7c6c18296ae9df6520832abd51ea4b` |
| actual run.py wrapper | `94dca8a7c90305f536a076aebc6c98db25e545193b6c4be7973057a78cc3d74f` |

The imported runner/client source hashes and hardware match the preceding
[Meta batch diagnostic](meta-rf3-grant-batch-20261126.md). Candidate reports
identify a dirty main checkout, including when executing the unchanged base
binary; the explicit binary and production patch hashes bind the comparison.
Runtime data is isolated disk4 XFS. Other live host workloads stayed running.
For each case (`base1`, `candidate1`, `base2`, `candidate2`), the actual wrapper
was invoked with the corresponding `base` or `candidate` binary:

```bash
AB_ROOT=/srv/compactfs-xfs/disk4/cpfs-auth-batch-ab-20261126.zNcuS0
AB_CASE=base1
AB_BINARY=base
GOMODCACHE=/root/go/pkg/mod GOCACHE=/root/.cache/go-build \
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/t.PwcyZy \
PYTHONDONTWRITEBYTECODE=1 python3 -u "$AB_ROOT/run.py" \
  --source-root /root/compactfs --binary "$AB_ROOT/$AB_BINARY" \
  --allow-dirty-source --work-root "$AB_ROOT" --profile smoke \
  --report "$AB_ROOT/$AB_CASE.json" \
  --summary-report "$AB_ROOT/$AB_CASE-summary.json" \
  --stage-timeout 600 --max-total-hours 1 --min-free-gib 10
```

Use new report names to repeat; existing evidence must not be overwritten.
These are same-host loopback diagnostics, not cross-host/power qualification.

Auth and command-layer ordinary/race tests, full test, vet and pure-Go build
passed. Tests exercise exact scope/order/clamp, bounds, late-item failure,
revoked caller/origin after gate catch-up, namespace policy, generation,
cancellation/Close and dropped RPC response without automatic replay. The first
full test/vet attempt found an invalid test-fixture authenticator reference;
it was corrected without changing production code or deleting tests, and the
final full gates passed. Both attempts remain in the artifact directory.
