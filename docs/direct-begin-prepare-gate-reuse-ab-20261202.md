# direct begin/prepare Gate reuse: exact-ELF c=1 A/B

Date: 2026-12-02

## Decision

`11f2ed84` (`perf(files): reuse generation-bound batch admission in begin
prepare`) completed all three valid pairs with zero integrity or stage failures,
but the paired median gain was **+1.481398%**. It is **BELOW_GATE** against the
predeclared 5% adoption threshold. The mechanism remains implemented; this
record makes no adoption or write-gap-closure claim.

The change removes one fresh Authority read admission from eligible
non-canonical fixed/raw `direct.begin_prepare` calls. It does not remove a Raft
write range, RF3 PUT, native Apply/Sync, or final publication Gate. The result is
consistent with that single control-path reduction and cannot close the
historical approximately 20.54x old/current write gap.

## Exact binding

The frozen run root is:

`/srv/compactfs-xfs/disk4/cpfs-gateab-20261202b`

| Artifact | SHA-256 |
|---|---|
| baseline ELF `24597564` | `ee55e06ffed44a0bc4e3df421897edce1da850f48b1632c2b627f17d55ec893a` |
| candidate ELF `11f2ed84` | `02d6a09fa5f2309368202aab0b69fefa824b4e207d457152499a16e4ef13f63a` |
| common current-SDK client | `1bd298f4ea8d4b6052cc3145b2625c888767ebe16b885f59b20bfb97c10c36d2` |
| frozen local verifier | `41f60d6d5a4009aca082f1c6d180dd6c13a9765bbc35e1f5f5e4d8c7a2c1c718` |
| frozen official verifier | `2d84ee7e4318957d41a29aa6992f57d870b0ffcf939be87044af8ecc9fe3feda` |
| frozen plan | `aeb2930ae6578ae1a78490a572385c3cad322c7a3db1c739564364c042df8903` |
| frozen predeclaration | `73ccefc0fc5c81ba659bba1f192051035ac864ae4d0483468f389fcf749f91ea` |
| frozen A/B orchestrator | `d762789a481b481b282e09a4812ffd16ce0f2619ee4ce588038af3cd99490c14` |
| completed ledger | `b587dd5f7e0e0193c9386342919dac5094f772e1bb18623a1f4bea2c6c758a75` |

Both product ELFs were exercised with the same current-SDK harness and client
compiled from `11f2ed84`. The baseline server is the exact `24597564` ELF;
the candidate server is the exact `11f2ed84` ELF. The harness ran from a clean
detached source tree with `CGO_ENABLED=0`, `GOWORK=off`, isolated
`GOCACHE`/`GOMODCACHE`/`TMPDIR`, and all data under disk4.

## Workload and case order

Each case used the frozen `smoke` profile, a fresh three-weight Meta and three
RF3 Data product topology, one writer, 1,000 measured 64 KiB whole-file writes
at c=1 and 1,000 at c=2. Measured `write` calls `CreateDataWriteClose`; setup
remains scalar. The fixed interleaved order was:

1. `pair1-baseline`
2. `pair1-candidate`
3. `pair2-candidate`
4. `pair2-baseline`
5. `pair3-baseline`
6. `pair3-candidate`

No valid case was retried or replaced. An earlier predecessor root,
`cpfs-gateab-20261202a`, remains marked `INVALID.md` because its local verifier
looked for the retained client at the wrong path. It is excluded from every
calculation here. The corrected root changed only that path assertion; the exact
client SHA requirement remained mandatory.

## Results

| Pair | Baseline c=1 ops/s | Candidate c=1 ops/s | Paired gain |
|---|---:|---:|---:|
| 1 | 120.458304 | 121.839429 | +1.146559% |
| 2 | 121.216661 | 124.587178 | +2.780573% |
| 3 | 119.967758 | 121.744958 | +1.481398% |
| Median | — | — | **+1.481398%** |

All three pairs were positive, but the predeclared gate also required a paired
median of at least 5%, so the final ledger correctly reports
`gate_status=FAIL` and `adoption=NOT_ADOPTED`.

Across the six cases:

- all 12,000 measured writes were `durable_closed`;
- c=1 used `combined` for all 1,000 writes in every case;
- c=2 had 24 baseline and 36 candidate `create_lease_fallback` files, with every
  remaining file on `combined`;
- every stage had zero failures and no errors;
- every case passed the frozen local verifier, including exact ELF/source
  binding, RF3 checkpoint, no remaining owned process and zero cleanup errors.

The repository official verifier was invoked and its exact `FAIL` output is
retained. It accepts `profile=evidence`, not the frozen `smoke` profile, and
reports the corresponding unsupported-profile/readback checks as failures. The
frozen A/B predeclaration explicitly records that this refusal is retained and
does not infer an official PASS; the independent local verifier enforces the raw
smoke evidence requirements. No result here is described as an official
verifier PASS.

## Scope

This is a same-host, multi-process loopback mechanism A/B only. It is not
cross-physical-host, physical power-loss, production capacity, or an old-source
single-writer comparison. The historical 10k comparison remains approximately
20.54x slower for the distributed write path. SIGKILL/reopen of the complete
whole-file operation, cross-host networking, physical durability and production
rollout remain OPEN.
