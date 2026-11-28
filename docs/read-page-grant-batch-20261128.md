# Read-page grant batch wiring

`files.Server.readGrants` now passes up to three independently approved read
page grants to the existing `IssueBatch` callback. Previously format-2 reads
used the scalar issuer for each target/page, even when Raft Meta supplied the
batch callback used for writes. A single-leaf RF3 read therefore requested
three separate Meta barriers and three external Auth RPCs. The new path uses
one fresh Meta view and one bounded external Auth batch RPC for those same
three credentials.

Each page retains its target, storage incarnation, namespace, volume, immutable
object list, plan/version and expiry. Pages remain bounded to 256 objects; the
issuer buffer is bounded to three pages. Final region/replica preference and
scalar-only fallback remain. Failed, canceled or incomplete batches discard
the entire plan, including failures after an earlier successful batch. No
failed batch falls back to local or scalar issuance.

The direct read's generation gate, authoritative snapshot, version checks,
Data HMAC and payload integrity checks remain on their existing paths. Write
lease/fencing, RF3 receipts, Sync and Apply boundaries are unchanged. The same
remote core/files path remains reachable from FUSE, Afero and NBD. This change
uses existing interfaces and wire formats and adds no option or migration.

The regression suite covers one, 128 and 257 leaves, exact token scope and
local-region order, later-page failure, cancellation, short/extra results,
scalar fallback and real three-Data write/readback. Overlaying the old
`direct.go` makes the new single-leaf regression fail because it ignores the
configured batch issuer.

External Auth must support the already-existing `token.issue.batch` method
when a batch issuer is configured. An older or failing Auth is rejected; a
failed batch is never replayed as scalar signing.

## Same-host diagnostic

The declaration fixed three pairs before execution, ordered
`base1 → candidate1 → candidate2 → base2 → base3 → candidate3`. Baseline is
clean detached `9fda8a7`; the candidate is that revision plus the preserved
production/test patch, built from a dirty main worktree. The wrapper and both
ELF hashes are recorded in `inputs.json`; raw reports also identify their
source/binary/client/harness. This is a diagnostic A/B, not formal old/current
qualification.

Each round starts three weighted Meta processes, three RF3 Data processes,
one external Auth and one Gateway. It seeds 256 files of 4 KiB, warms with
256 complete reads, then performs 3,000 deterministic random reads at c=1
and c=8. Every measured operation includes Lookup, OpenData, full byte
comparison and Close. A final sequential read covers the entire population.
Read cache, read-ahead and writeback remain disabled; codec is raw, chunk is
1 MiB, metadata is bbolt, sync mode is backend. Both variants run with
`CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 GOGC=200`. All data stays in a new
disk4 directory. OS caches are warm and unrelated live host workloads remain.

The declared gate is at least 5% median paired c=1 throughput improvement,
with c=8 median regression no greater than 5%, all reads verified, zero
failures and no owned processes remaining. No parameters changed after runs
started.

| Pair | base c1 ops/s | candidate c1 ops/s | base c8 ops/s | candidate c8 ops/s |
| --- | ---: | ---: | ---: | ---: |
| 1 | 324.531 | 401.495 | 694.674 | 707.335 |
| 2 | 326.843 | 417.937 | 685.662 | 714.946 |
| 3 | 347.309 | 426.201 | 700.636 | 704.929 |

The median paired observation is +23.715% at c=1 and +1.823% at c=8. All
36,000 measured reads verified their complete expected bytes; all six reports
are successful and report zero owned processes remaining. This supports
adopting the bounded read issuance change within this small diagnostic, with
no confidence interval or claim about 10k/1M populations, cross-host scaling
or power loss. The roughly 20.6× historical write gap remains unresolved;
this change is not a write-path speedup.

Artifacts are retained at
`/srv/compactfs-xfs/disk4/cpfs-read-page-batch-20261128.ik7d4bqr/`.
`inputs.json` SHA-256 is
`d73cf7195a70975ba5ccb0df04484666b5d263aea55093d4c246b53094f6fede`.
Affected normal tests, files race, root full test, vet and pure-Go
`bin/compactfs` build passed before the six timed runs. The old-source
negative control log and every test/report artifact remain in that directory.

Independent read-only audit passed 1,834/1,834 checks and the declared
adoption screen. It recomputed worker payload SHA-256 values, read counts,
byte totals, stage timing/throughput and the paired comparisons, and checked
source/ELF hashes and actual three-Meta weights. A separate live `/proc` scan
found no references to any of the six owned run directories.

`independent-audit.json` SHA-256:
`b455dcffbebd5c912db8c853b9c97a795dcc218b9996a743a821bc415d9efa0d`.
`independent-audit.py` SHA-256:
`238f8585c8e285c9fcad69f2ec1c04199573f29140c8a5f32dc3168d93162298`.
The audit script's first two schema-error outputs are retained separately;
the original benchmark reports were never rewritten.
