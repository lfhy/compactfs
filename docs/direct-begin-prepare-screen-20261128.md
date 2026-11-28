# Complete raw begin/prepare diagnostic: NOT_ADOPTED

The candidate combined `direct.begin` and `direct.prepare` into one optional
`direct.begin_prepare` control request. It passed correctness gates, but did
not meet its declared throughput screen and has been fully withdrawn. Current
production retains the two ordinary requests; no new capability, distributed
interface, CLI option or volume format is shipped by this step.

The earlier read-page batch change `c44d484` remains in production. Its read
improvement does not close the historical approximately 20.6× 10k write gap.

## Candidate and boundaries

The seven production Go files and five test files are preserved as
`candidate.patch` in the artifact directory below. Four new files, including
all three new test files, are additionally retained under `parked/`; eight
modified tracked files were restored byte-for-byte to `c44d484`. Existing
regressions were retained, including their original assertions after withdrawal.

The candidate required fixed/raw, an explicit disabled `HistoryEnabled()`
capability, and server-side authoritative coverage `offset == 0` and
`0 <= snapshot.Size <= request.Size <= min(chunk, MaxIO)`. It retained durable
Acquire, two fresh generation Gates, ordinary placement preparation, RF3 PUT
joining, receipt checks, publish/commit, CAS, Apply, Sync and fencing. It did
not remove the old-image read grants built by the ordinary begin path.

Only explicit pre-Acquire `busy` or `fallback` responses authorized another
request. Errnos, late EAGAIN, transport failures and lost ACKs did not replay.
A mutation pin covered both phases; failed preparation cleaned only the exact
lease pointer installed by that request. Prepared ownership and asynchronous
best-effort durable lease cleanup remained distinct. These local resource
owners were not distributed consistency proofs.

Fourteen new top-level tests exercised first/equal/growing writes, old-tail
fallback, canonical Existing, optional capability and reconnect binding,
malformed responses, explicit busy classification, second-Gate refusal,
Quiesce, cancellation, Close, late Acquire/signing and lost ACKs. Two overlays
that deleted Gate2 or retried late EAGAIN both failed the new regression.

Affected files/server/Auth tests, files race (49.805s), root `go test ./...`,
`go vet ./...`, and the pure-Go trimmed product build passed before timing.
The first integration run's three new tests accidentally negotiated the old
helper capability and one old RPC-count assertion needed adaptation; all four
failures and the subsequent fixes/tests remain in the original logs. They
were not converted into PASS by editing those logs.

## Declared A/B and actual observations

The declaration was fixed before timing. The order was
`base1, candidate1, candidate2, base2, base3, candidate3`. Every fresh round
used three weighted Meta processes, three RF3 Data processes, external Auth
and Gateway on this host. Baseline was detached clean
`c44d484b85d204e2639861b8c6a72086df29e847`; candidate was that source plus the
frozen dirty patch. `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 GOGC=200` applied
to both. Raw codec, 1 MiB chunks, bbolt, backend sync and disabled read cache,
read-ahead/writeback were fixed; unrelated host workloads continued.

Each round performed 64 setup writes, then 1,000 new 4 KiB file writes at c1
and c8, with one full sampled readback per 64 operations per worker. Each
write included CreateData, WriteAt, File.Sync(true), Close. Operation latency
excluded sampled verification; throughput covered its worker loop. Each case
then read and byte-verified all 1,000 final files sequentially. This is a
small same-host diagnostic, not formal old/current, multi-writer scaling,
10k/1M, cross-host or power-loss qualification.

The gate required c1 median paired improvement >=5%, c8 median regression
<=5%, zero failures, complete final verification and zero owned residue.

| Pair | base c1 ops/s | candidate c1 ops/s | base c8 ops/s | candidate c8 ops/s |
| --- | ---: | ---: | ---: | ---: |
| 1 | 109.434 | 114.898 | 136.202 | 137.502 |
| 2 | 113.473 | 114.646 | 134.742 | 133.212 |
| 3 | 109.210 | 116.065 | 136.218 | 135.874 |

Paired c1 changes were +4.9929637955%, +1.0337260846%, +6.2768977200%;
median **+4.9929637955%**, below 5%. Paired c8 changes were +0.9544646921%,
−1.1355034065%, −0.2525363755%; median **−0.2525363755%**. Rounding c1 to 5%
would incorrectly award the screen. The result is **NOT_ADOPTED**.

All six runs returned exit 0, with 12,000 measured writes, 12,000 final
complete reads, 192 sampled write verifications and zero failures. Independent
read-only audit passed 887/887 evidence-consistency checks; a separate `/proc`
scan examined 1,159 live processes and found no references to the six owned
work roots. Correctness and evidence-consistency PASS do not award adoption.

## Retained evidence and limitations

Everything remains at
`/srv/compactfs-xfs/disk4/cpfs-begin-prepare-20261128.in9p5eh4/`.
No data was written to or removed from `/data1`.

- `inputs.json` SHA256: `c9d9581d91e031058508f0fb0539bdd32a09200461b493fa2ac4bc9878c6089e`.
- `candidate.patch`: `e2c7379a9b767be12debead8204cb74d9585488e670eead958f44c6d4b783d5b`.
- Baseline ELF: `c07e6d27329ee6333875dd80902d4cb878ec9db1bde677ccff8112c9c44b78bc`.
- Candidate ELF: `d0c4f11dd1dd6db4d8ef645b5468ba8c82b2778f1106af15e70df989c9bbbc4d`.
- `independent-audit.json`: `acbdf242392315ac2f20be67fe62d8e659193c3f592461c073f15ff0db722c95`.
- Auditor: `facf6143abfb87ccd76d25abbd710639608b8b4a7798c33c0474d1f74ad52ed1`.

Baseline ELF contains no VCS stamp although the recorded build used
`go build -trimpath` in the detached worktree without explicit buildvcs or
GOFLAGS overrides. Exact ELF hashes and clean source state were checked;
this is not independent compiler provenance. Candidate carries c44+dirty.
The auditor's first assumption that baseline must embed VCS caused three
failures; that script/output/manifest is retained under
`*.v1-assumed-baseline-vcs`. V2 reports the limit explicitly. The base ELF
also lacks the candidate `handleDirectBeginPrepare` symbol.

The producer records the underlying harness as runner; actual wrapper and
launcher identities are bound separately in `inputs.json`. No raw report,
summary, worker output or manifest was rewritten.

The next cost to investigate is repeated consensus-database freelist writes.
Metadata already uses bbolt NoFreelistSync, while weighted Raft/Authority do
not. This is a source asymmetry, not proven attribution of aggregate I/O or
a measured speedup; Sync, quorum and recovery must remain intact in any
separate candidate. HashiCorp multi-member conversion/operator fence,
cross-host, power-loss, online rebuild and current formal performance remain
open.

After withdrawal, the restored production files package, root full tests, vet
and pure-Go trimmed build all passed again; those logs use the `withdrawn-`
prefix in the same artifact directory. New local documentation links and
`git diff --check` passed.
