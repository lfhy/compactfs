# Scalar prepared-turnover screen — NOT_ADOPTED

The frozen three-pair screen did not meet its scalar timed threshold: median **+2.688042%**, with two positive pairs, below the predeclared **+5%** minimum. K8 median +0.000463% passed its predeclared median ≥ −5% guard. No round was replaced or rerun; the candidate stays outside main.

| Pair/order | Scalar timed | Scalar exec | K8 timed | K8 exec |
|---|---:|---:|---:|---:|
| 1/AB | +2.688042% | +1.302768% | +0.000463% | -0.824798% |
| 2/BA | -0.990375% | -4.372596% | -3.896324% | -5.284705% |
| 3/AB | +4.675686% | +2.241026% | +0.761406% | +2.700329% |

Gains are paired B/A − 1 in files/s; timed is primary, exec includes worker setup. All raw durations, rates, RPC method counts and per-voter journal counters are in the accompanying JSON.

A is clean `4f0eadc8d64473290f8e99689eee65041eec3d11`; B adds only the four production files listed in JSON (patch `6cc8fcdc921a19ac6ca1458706c4b3908668c05a5b6461607d722ae9fdd899d7`). The candidate borrows exact cleanup tokens into scalar's existing prepared create/Acquire range; K8 is unchanged. It preserves the separate baseline panic-cleanup fix. Main was `6867eb2a` during measurement and is not either measured ELF.

| ELF | SHA-256 |
|---|---|
| A | `b859632cb18049334bdbeb7dfaba1d49994d6cc472c4230c758cfe6f7030d367` |
| B | `fe107079952f1b324f9e0f958c7a3b77c7496019308cdf5cf3cd653cb40609d6` |
| SDK | `e9ed66fa9750f201eef0b980995daf67c2598942b67bc9821c002d8206d964ea` |
| count_records | `b068e28d74e3b3b439d5754124dca23f91fbefb379200f2e8900b830b21f7c80` |

The same previously verified actual-RPC-counted private SDK ran both products. Its instrumentation and the enhanced offline observer are outside product code. The fixed matrix used three fresh weighted Meta voters and RF3 Data, 384 measured + 64 warm files per scalar/K8 branch, one writer, 64 KiB fixed/raw payloads, backend Sync, GOMAXPROCS=2 and GOGC=200. MaxPlans/cache follow the bound base defaults and generated argv/config.

All six product runs and producer audits exited zero. The sole terminal independent audit exited zero. All **5,376 created files** were fully read back; all retained RF3 paths matched SHA-256, all 5,376 writes reported actual `combined` / `durable_closed`, and 28,162 actual RPC attempts/writes had zero cap refusals. These are same-host loopback results.

| Full-window per Meta voter | A (pairs 1/2/3) | B (pairs 1/2/3) |
|---|---:|---:|
| `acquire_commands` | 896/896/896 | 896/896/896 |
| `acquire_with_remove_commands` | 0/0/0 | 449/448/449 |
| `acquire_remove_unique_ids` | 0/0/0 | 566/549/566 |
| `acquire_remove_guaranteed_unexpired` | 0/0/0 | 566/501/566 |
| `acquire_remove_expiry_ambiguous` | 0/0/0 | 0/48/0 |
| `release_v1_commands` | 2/2/2 | 2/1/2 |
| `revoke_v2_commands` | 26/26/26 | 10/13/10 |
| `revoke_v2_targets` | 838/832/838 | 280/344/280 |
| `authority_committed_entries` | 2927/2913/2927 | 2897/2892/2897 |

Each case’s three Meta voters agreed on these counters; JSON retains every voter and its token-binding digest separately. These are whole-cluster-window counts covering warmup, scalar, K8 and cleanup, not branch-specific attribution. Remove and independent release/revoke facts do not establish completed-cleanup provenance: **UNKNOWN**. Fewer standalone cleanup commands are observed; this does not prove one saved Authority range per file or sufficient throughput gain.

| Observation budget | Count |
|---|---:|
| Producer observations | 651,256 |
| Sole terminal KV/RF3 visits | 219,174 |
| Complete case observations | 870,430 |
| Fixed prefix conservative precharge | 30,000 |
| Terminal fixed visits | 41,899 |
| Cases + precharge + terminal fixed | 942,329 |
| Cases + full 90,000 fixed reserve | 960,430 |
| Frozen reservation / user cap | 990,000 / 1,000,000 |

The named model deliberately overlaps retained records, read audits, Tx.ID observations, logical operations and actual RPC records. It includes 126 first and 126 terminal DB-audit operations and the full terminal audit. Each stopped DB audit is one operation; complete page/meta/inline validation still executes as diagnostic substeps. `verified_page_bytes` counts reachable noninline header pages × page size, excludes overflow spans, and is not total physical bytes read. All transient/overwritten internal historical writes remain **UNPROVEN**; budget PASS applies only to the named model.

The Go observer verifies original Entry XXH3 hashes and sequence/Previous/decision/stable-cut/token facts during its existing single KV pass. Python independently checks complete reachable native page/KV structure and linked state/token counters/digests in the same required pass; it does not recompute XXH3. Both producer and terminal scans claim no-replace ownership before reading and retain failures. Candidate full affected normal/race, repository tests, vet and pure-Go build passed; enhanced tooling normal/race and bounded positive/negative fixtures passed. Correctness PASS does not change the failed performance decision.

Frozen PLAN: `be49b7e26b938457ba389b76a5924f155b1f922b3529ff5b9b0ad704654c91e8`. Raw terminal result: `8b824b5b2f154eca1050728da6c7df1d2a650adeb34bbb94974388db9d1e65f5`. Original evidence remains at `/srv/compactfs-xfs/disk2/cpfs-prepared-turnover-ab-prep-20261203-4xnlp7ka`. No product DB/object rescan was performed to write this report.

Formal old/current at current HEAD, cross-host, physical power-loss and general export-path performance remain OPEN. `writerlease.Manager.PrepareAcquireAfterRelease` exists only in this isolated rejected candidate; main has no such new API. No production interface or format is adopted. The previously accepted `31b33613` native-prefix/WAL-suffix result stays bound to its own A/B; percentages from the two screens are not added.

The documentation-only main step rechecked all 1,581 unchanged Go/module inputs and reran `CGO_ENABLED=0 GOWORK=off go test ./...`, `go vet ./...` and `go build -trimpath -o bin/compactfs .`: exit 0 (wall 1.711s/0.505s/1.349s, valid test cache reused). Main affected normal/race evidence remains [the native HeadHash fix](native-migration-headhash-20261203.json); no Go or concurrency behavior changes in this step. See the sanitized [complete results](files-prepared-turnover-screen-20261203.json).
