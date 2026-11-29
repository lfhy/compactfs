# Product-commit old/current comparison

The formal same-host comparison was rerun from a clean detached product source
at commit `5a264c05765329dfed376405cca4a4274804b1af` (tree
`732086d3bed79aeddea3a48cfa1264e035f5bf82`) against legacy
`f761ef6e81df0251e7d88975bea052b35d62916c` (tree
`12c5a669cb345c45d94996a6805a4b35e434297f`). It used three fresh rounds at
scales 1,000 and 10,000, 4 KiB payloads, 1 KiB appends, one SDK writer, three
Meta voters and three RF3 Data processes. The run occupied 35m16s on the
isolated disk4 root and did not use `/data1`.

The producer report is
`/srv/compactfs-xfs/disk4/cpfs-oldcmp-run-5a264c05/report.json` with SHA-256
`896f2097c9bd733d2b64fc7daeba675c110d344793000a0a92edc32e01de1eb4`.
The independent verifier output is the sibling `verified.json` with SHA-256
`25272e94587135bd6643dbb99f4b2c581cc667f9ed1bd9e26cda165d9c26eee9`.
The verifier was invoked with the current commit/tree explicitly and returned
`status=pass`, `success=true`; all six raw reports per side had zero failures,
exact sampled/full readback checks, valid alternating time order, clean process
and work-directory state, and rehashed retained ELF artifacts.

Selected median throughput (current / legacy, ops/s) was:

| operation | 1,000 | 10,000 |
| --- | ---: | ---: |
| write | 115.045 / 2,430.605 (0.047332×) | 112.066 / 2,260.045 (0.049586×) |
| append | 105.695 / 1,908.486 (0.055382×) | 103.760 / 1,867.874 (0.055550×) |
| random_write | 126.318 / 1,962.794 (0.064356×) | 124.520 / 1,923.454 (0.064738×) |
| create | 723.533 / 15,628.018 (0.046297×) | 756.146 / 14,115.365 (0.053569×) |

The comparison is a same-host single-writer durability comparison between a
legacy in-process Afero path and the current distributed topology. It does not
prove cross-host scaling, power-loss recovery, or a production performance
target. The roughly 20× write gap remains OPEN; no Sync, quorum, RF3 or native
confirmation boundary was weakened to improve it. A safe production
optimization still requires a matched server-side phase A/B and the existing
5%/2-of-3 admission rule.
The repository has since added documentation-only commit `d9f0e4a6`; the
measured product source and verifier binding remain the explicit `5a264c05`
commit/tree above.
