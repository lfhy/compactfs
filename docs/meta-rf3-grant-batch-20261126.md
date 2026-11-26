# Meta RF3 replica grant issuance

The direct path previously called `Server.issue` once for each healthy replica.
On Raft Meta each call ran a fresh `Authority.Check` before signing. An RF3
object therefore performed three serial Meta quorum barriers to obtain its
three separately scoped transfer credentials.

`cluster.BatchIssuer` and the optional `files.ServerConfig.IssueBatch` callback
allow one approved object to issue its replica credentials together. Direct
grant construction first resolves all available replica targets and requires
three for a write, then invokes the callback once. The callback returns one
credential per grant in the original order. Errors, cancellation and a response
with the wrong credential count discard the complete response. An absent batch
callback preserves scalar issuance; a failed batch never falls back to scalar
or local signing.

Raft Meta supplies `authorityBatchIssuer`, which enters a fresh
`Authority.ViewBarrier` for each batch and calls the raw signer within that
view. It does not call the scalar issuer wrapped by `Authority.Check`, because
that would acquire the same Authority gate recursively. The view retains the
existing weighted or HashiCorp quorum, applied-state and migration-fence
checks. The default and child namespace services use the same batch issuer.
Paired and eventual services keep their existing scalar path.

Each replica still gets its own token. Namespace, volume, target node, storage
incarnation, descriptor-derived object identity, plan ID, upload ID, attempt ID
and absolute expiry retain their exact values. There is no wildcard target or
combined upload scope. Descriptor verification, RF3 receipts, placement publish,
the durable writer lease and final namespace admission remain on their existing
paths. FUSE, Afero and NBD remote writes continue to use this direct protocol.
There is no new CLI flag, volume format or wire version.

At the first-stage change recorded here, external Auth remained an independent
signer with three
`token.issue` RPCs and preserves Auth's own admission and authorization checks.
The Meta view stays held until those calls finish. That can increase concurrent
waiting even though it removes two Meta quorum barriers. End-to-end improvement
requires repeated controlled A/B runs with identical workload, RF3 and durable
acknowledgement boundaries; a reduced barrier count alone proves no throughput
gain.

The subsequent [external Auth batch](auth-grant-batch-20261126.md) change replaces
those three RPCs with one bounded RPC while retaining both independent gates.
The measurements below remain evidence for the first-stage change alone.

The focused tests cover read/write exact token scopes and order, scalar
fallback, failure with partial credentials, short/extra batch results,
cancellation, RF3 availability before signing, and actual three-Data HTTP
write/readback using real HMAC tokens and signed receipts. Command-layer tests
require a fresh view per call and verify that all signatures occur inside it;
they reject a failed gate, a late gate failure, a second-signer error and
cancellation without exposing partial results. A real non-serving Authority
also rejects the batch before the signer runs. These same-host tests do not
qualify cross-host networking, power loss, production rollout or formal
old/current performance.

## Repeated same-host diagnostic

Two interleaved pairs ran in order `base1 → candidate1 → base2 → candidate2`.
Base was a clean pure-Go build of `7d91aed`; candidate was that tree plus the
production patch recorded below. Each run started a fresh three-voter weighted
Meta cluster, three RF3 Local Data processes, one external Auth and one Gateway.
Both stages created 400 fresh files with 256-byte raw payloads, at concurrency
1 and 8 respectively. Every operation includes `CreateData`, `WriteAt`,
`Sync(true)` and `Close`; writeback and read cache are disabled, chunk size is
1 MiB and the namespace engine is bbolt. Counts are file operations, not bytes.

| Run | c=1 wall seconds | c=1 P50 µs | c=8 wall seconds | c=8 P50 µs |
|---|---:|---:|---:|---:|
| base1 | 5.921329 | 14538 | 5.059173 | 89888 |
| candidate1 | 5.871147 | 14253 | 4.870419 | 84703 |
| base2 | 5.971408 | 14538 | 5.036126 | 89888 |
| candidate2 | 5.871063 | 14253 | 4.890940 | 86397 |

The two-run median wall reduction is 1.27% at c=1 and 3.31% at c=8. These small
observed differences have no confidence interval and are not formal performance
qualification. All four runs report 800 successes, zero failures and no owned
processes remaining. Both stages separately compare newly created object path
sets and per-object SHA-256 across all three Data roots (800 descriptor/payload
objects per stage). Clients also sample complete file readback (10 at c=1,
16 at c=8). This is content correlation, not an API receipt transcript or
per-success object mapping proof. No cross-host or power-loss claim follows.

Artifacts, logs, exact production patch and the actual wrapper are retained in
`/srv/compactfs-xfs/disk4/cpfs-grant-batch-ab-20261126.0GtrMC/`.
`diagnostic-manifest.json` binds the four full reports and summaries and has
SHA-256 `325028524d66f61a0a7b51d4c4cfebcb9e4f9753945aa35cf61131db9a626307`.
The wrapper imports the tracked benchmark runner, so its actual invocation and
hash must be read alongside the runner's embedded command and hash:

| Artifact | SHA-256 |
|---|---|
| base binary | `d55784383dd7f9de6d82d5f3f88380fcc4fffe6e4dc3af0336ee27269a942f97` |
| candidate binary | `8620703c8be1434ca5a7adec9b432fbb3e0d94394a4140602a52e87b1ad9bc5f` |
| candidate-production.patch | `5c6ab53a95ba212604124005f44591c40af2378b9631465f6714275808d44915` |
| actual run.py wrapper | `0f661bfee328c7691535b04fc4ae8ee90cbaeccf8b6dc3395d45d830b4419a87` |
| imported benchmark runner | `daa4750916d977d5fffeebb41dfe237eebd8f43ac9bd44f3292855b1319e1776` |
| client source | `3fc6f11524f2591aec35f53b152d36d6bff647e1465446336e017e6fd17297b7` |

The host is Linux `6.12.0-211.73.1.el10_2.x86_64`, Go 1.26.0, two Xeon Gold
6336Y sockets / 96 logical CPUs; all runtime data is on isolated disk4 XFS.
Other live host workloads were not stopped. Candidate reports identify a dirty
source tree; the explicit patch and binary hashes bind what was measured.
Even the later base2 report observes that dirty checkout, while its executed
binary remains the unchanged base hash.

Affected normal/race tests and full test/vet/pure-Go build gates passed. The
first full test attempt failed two Unix socket binds because its disk4 TMPDIR
path exceeded the Unix socket length limit; the same suite passed with the
short isolated `/srv/compactfs-xfs/disk4/t.PwcyZy` TMPDIR. Both logs are retained.
No Sync, RF3 or quorum requirement was disabled to obtain these results.
