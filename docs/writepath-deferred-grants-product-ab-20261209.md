# Product multi-process K=8 deferred-grant A/B (2026-12-09)

## Scope

This is a same-host, real product multi-process diagnostic of the deferred
generation-grant change from commit `711-1283a` (`perf(files): defer batch
prepare grants to one generation view`). It is not a cross-host, power-loss,
24-hour or formal performance qualification.

- Control binary: SHA-256 `1c49bf167c17410c1e0c9819b8fc61b0c2fa537297aee98bfcffb9e8c030bb27`,
  built from `d361b24b` (the parent of the deferred-grant commit).
- Candidate binary: SHA-256 `72d88d60ce57d44235d4e53fb2937af0024081af4bccd761560d595a7af972fb`,
  built from `0caa16d0` (current HEAD; the only write-path difference in this
  range is the deferred-grant change).
- Harness: `scripts/benchmark-multiwriter.py --profile batchcmp
  --batchcmp-files 1000`.
- Topology per run: one Gateway + independent Auth + three Meta Raft voters +
  three independent RF3 Data processes + one independent writer process, all
  loopback TCP on one host.
- Each run creates a fresh isolated cluster under `/srv/compactfs-xfs/disk4`.
  The K=8 stage writes 1,000 files in 125 `CreateDataWriteCloseBatch` requests;
  every file must return `combined` / `durable_closed`, followed by full
  readback and the harness RF3 object/byte correlation check.

## Results

Three paired rounds, each pair on fresh clusters, old then new:

| round | old files/s | new files/s | old p50 | new p50 | old p99 | new p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 230.94 | 255.22 | 34.064 ms | 30.853 ms | 38.362 ms | 35.440 ms |
| 2 | 228.03 | 256.68 | 34.745 ms | 30.853 ms | 38.362 ms | 34.064 ms |
| 3 | 220.99 | 252.11 | 34.745 ms | 30.853 ms | 48.652 ms | 46.763 ms |
| median | 228.03 | 255.22 | 34.745 ms | 30.853 ms | 38.362 ms | 35.440 ms |

Median files/s: +11.92%. Median p50: -11.2%. Median p99: -7.6% (three
samples only; not a tail-latency qualification).

The scalar 1,000-file lane stayed effectively flat across the same binaries:
median 109.61 vs 108.21 files/s (-1.28%), p50 9.039 ms both. This supports the
interpretation that the batch gain comes from the deferred-grant change rather
than a general harness shift.

Every measured stage reported zero failures and full readback. The harness
`batchcmp` check reports 4,000 new backend object paths and every SHA-256 digest
identical across the three independent Data backends.

## Artifacts

All runs retained under `/srv/compactfs-xfs/disk4`:

| lane | work directory | report SHA-256 |
| --- | --- | --- |
| old 1 | `cpfs-multiwriter-benchmark-bkdy6h73` | `053a6fd31cbc507e3e464af4d50c13e010e02aff41405dcbf62ad277d985ad07` |
| new 1 | `cpfs-multiwriter-benchmark-c4bq5fl0` | `f804c84e47e51a6da0f1908f548e0b3d5847678497a187838ba7601477e17676` |
| old 2 | `cpfs-multiwriter-benchmark-pa9rwgdq` | `c3768c7ddebda794eaeecb302ea0a3f32f5bce9e993f525101f782100e53c660` |
| new 2 | `cpfs-multiwriter-benchmark-ewlklexv` | `5426a58b0307766dd0e328ee48e7f90f4367d971c43475efc622a9c984d048a3` |
| old 3 | `cpfs-multiwriter-benchmark-1bswmpg4` | `414554433102922a9eee9cb11a62e97c7c36cafa0c06a32a09b4d0c7e7bf7153` |
| new 3 | `cpfs-multiwriter-benchmark-_s1gwxvy` | `7b06db0349aff62d37ac27e2a09215104f09aa1ce6f1cec6d1b825661292b991` |

The harness records the source tree HEAD (`0caa16d0`) for every run because both
lanes were launched from the same clean source root; the binary SHA-256 above
is the lane identity. The old binary path is
`/srv/compactfs-xfs/disk4/mw-deferred-product-ab-20261209/compactfs-old`.

## What this does not prove

- No cross-host, physical power loss, 24-hour retention or 32-writer tail.
- No 10k/100k/1M product run in this matrix; 1,000 files is a bounded
  diagnostic, not the historical 1M-file qualification.
- No claim that the fixture A/B and this product A/B compose into a formal
  performance result.

