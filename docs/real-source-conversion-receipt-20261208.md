# Real weighted source capture to conversion receipt

Date: 2026-12-08

## Scope

This record continues `docs/native-preview-fence-20261208.md`. The same
product-ELF three-weighted-Meta + three-RF3-Data source run now carries the
real lifecycle past the stopped native plan:

1. authenticated source capture at a stable weighted cut;
2. `writerlease` snapshot-domain materialization;
3. native preview plus fence install in one `Files.Quiesce` barrier;
4. business write refused while fenced;
5. every source process stopped;
6. offline Authority migration manifest published from the captured cut;
7. ordinary exclusively-locked native plan reproduces the fence native ID;
8. captured membership evidence published and checked at the source;
9. three-member HashiCorp target manifest built with real TLS peer pins;
10. `PlanHashiCorpAuthorityConversion` publishes the CPFSAIM1 image artifact
    and canonical conversion receipt;
11. `VerifyHashiCorpAuthorityConversion` re-reads the artifact and receipt and
    re-validates every source/native/target binding.

The target manifest here is a real three-member identity, but no HashiCorp
process was started in this step. Seed, first-start activation and serving are
the next commit.

## Evidence

`TestMetaMigrationSourceCaptureProcesses` passed in 6.36s:

- root:
  `/srv/compactfs-xfs/disk2/mw-convert-ai6EUipL/meta-source-capture-3151415834`
- native/fence ID: `3761ac8efd3defebf4c7bb814bfe939e`
- target digest: `470b47010ecb367cff383e7932f556806f37dd57a297d4ca7df7f6397d3c610e`
- conversion receipt SHA-256:
  `5fd7fb324abee0e10bda98e3652674b48b0187ebc1d675bbf980b3cef1a91f0d`
- receipt:
  `.../conversion-receipt.json`

The test asserts the conversion result's native ID equals the durable fence
native ID, the source fence ID and Authority migration ID equal the captured
source, and the target digest equals the published target manifest. The
read-only inspect result must reproduce the same receipt digest and native ID.
It fails closed on any payload, receipt, membership, native or target drift
before a receipt is published.

## Boundary

Same-host loopback mechanism evidence only. It is not a production operator
drain, cross-physical-host placement, physical power loss or formal performance
qualification. The real three-process HashiCorp consumer, seed/restore,
first-start activation, pre-cut readback, post-cut write, leader SIGKILL and
old-writer rejection remain OPEN.
