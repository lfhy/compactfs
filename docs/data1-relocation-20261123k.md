# `/data1` six-group artifact relocation (2026-11-23)

This round migrated 57 exact, previously audited artifact roots from `/data1` to a
separate NVMe/XFS filesystem and atomically replaced each original top-level
directory with an absolute symlink to the corresponding archive directory. It did
not move or modify the 11 explicit `G-MF` exclusions or any path outside the
57-path candidate list.

The migration is recoverable, not physical erasure. The disk2 archive remains the
authoritative data owner and must not be deleted while the original-path symlinks
are in use.

## Roots and scope

- Relocation root:
  `/srv/compactfs-xfs/disk2/data1-relocate-20261123k.gwbftO`
- Archive data root:
  `/srv/compactfs-xfs/disk2/data1-relocate-20261123k.gwbftO/data1`
- Source mount: `/data1` on `/dev/nvme3n1`, XFS
- Archive mount: `/srv/compactfs-xfs/disk2` on `/dev/nvme2n1`, XFS
- Temporary source-side staging:
  `/data1/.data1-relocate-20261123k.jCGHWB` (deleted)
- Exact candidates: `57` entries in evidence `docs/candidates-57.txt`
- Explicit exclusions: `11` entries in evidence `docs/excluded-gmf-paths.txt`

The six audited groups were G-AB (23 roots), G-CTX (1), G-SPDK (2), G-CODEC (1),
G-GW (3), and G-PF (27).

## Safety gate

The preflight recorded zero active process cwd/root/exe/fd/maps/cmdline references,
zero registered candidate worktrees, zero nested `.git` markers, zero nested mounts,
and zero pre-existing broken symlinks. No `G-MF`, user/model/AI data, active
`datanext2`, `tiered-vgpu`, CompactFS/Multi-Writer evidence, xfstests, FPGA
source/bitstream/report, or unknown path was touched.

The exact 57 top-level paths were copied with one `cp -a --reflink=never --parents`
invocation. Each source directory was exchanged with a pre-created absolute symlink
using `renameat2(RENAME_EXCHANGE)` on the same filesystem. The exchanged source tree
moved into one unique staging root and was deleted only after archive comparison and
two complete post-publication verifications passed.

## Tree and integrity

| Measure | Result |
| --- | ---: |
| Top-level published symlinks | 57 |
| Regular files | 861,807 |
| Child directories | 15,726 |
| Internal symlinks | 3 |
| Descendant entries | 877,536 |
| Records including top roots | 877,593 |
| Hardlink groups | 0 |
| Regular-file logical bytes | 2,952,819,683 |
| Archive apparent bytes (`du -sb`) | 2,952,819,751 |
| Archive allocated bytes (`du -sB1`) | 2,977,882,112 |

All three internal symlinks point to existing `/usr/lib64` libraries. No pre-existing
broken link was introduced.

Manifest SHA-256 values:

| Manifest | SHA-256 |
| --- | --- |
| Source | `27eb8da2e5b66ae061e3bec86651f89a5ad9e1d27fe43df3e73807395437d3c9` |
| Archive | `cca5d4bf3c7af59377173cededb89328c19fb7bab3a1dd94eb72a9a182d4b920` |
| Post-publication 1 | `63638f084a77bb9d54277109a7f20f9edf086368f82f9a2ea26f0727627d1636` |
| Post-publication 2 | `63638f084a77bb9d54277109a7f20f9edf086368f82f9a2ea26f0727627d1636` |
| Post-staging-cleanup | `63638f084a77bb9d54277109a7f20f9edf086368f82f9a2ea26f0727627d1636` |

The source-versus-archive, source-versus-post1, source-versus-post2, and
source-versus-post-cleanup comparisons all report `PASS`. Missing, extra, metadata
mismatch, SHA-256 mismatch, and hardlink-identity mismatch counts are all zero. Each
pass recomputed SHA-256 for all 861,807 regular files. Source/archive comparison
covered 877,593 xattr digests; both original-path passes covered 877,536 descendant
records plus all 57 top-level symlink targets.

## Space and inode ledger

| Metric | Before | After | Delta |
| --- | ---: | ---: | ---: |
| `/data1` used bytes | 2,290,138,906,624 | 2,287,352,426,496 | **-2,786,480,128** |
| `/data1` used inodes | 1,332,024 | 454,488 | **-877,536** |
| disk2 used bytes | 848,131,866,624 | 852,610,871,296 | +4,479,004,672 |

The `/data1` inode drop exactly equals the descendant entry count. The disk2 increase
includes the archive, manifests, and unrelated concurrent activity; the archive
`du` value above is authoritative for archive allocation. The separately summed
current per-group `allocated_bytes` values total 2,977,878,016 B, just 4,096 B below
the archive `du`, because per-group and whole-tree allocation accounting can differ.
The earlier six-group audit did not retain a raw, independently verifiable allocation
total, so this record makes no cross-round allocation-gap claim.

This is a cross-filesystem relocation, not a backup to another host. Losing disk2
breaks the original-path symlinks. `/data1` still uses about 2.287 TB, predominantly
protected user, AI, FPGA, `datanext2`, and `tiered-vgpu` data; no large deletion was
performed without a separate evidence-backed scope.

## Evidence

The authoritative evidence remains outside Git:

`/srv/compactfs-xfs/disk2/data1-relocate-20261123k.gwbftO/docs/`

- `FINAL_REPORT.md`: execution, verification, failure boundary, and recovery detail
- `candidates-57.txt`: exact source paths; SHA-256
  `177547c7b7b74964d7cef3ddcdc23fb098857c27f921a5af169cb72d06e44ab6`
- `published-symlinks.tsv`: exact source-to-archive mapping; SHA-256
  `7f084b91f97da8a6d9701cfecb684b289c93af8039a45a8175caa701da513ec5`
- `final-operation-summary.json`: machine-readable counts and ledgers
- Four comparison JSON files: all `PASS`
- Large TSV manifests: source, archive, post1, post2, post-cleanup
- `checksums.sha256`: evidence index containing 65 file digests; SHA-256
  `e95fadc775254c7d5071e1c8e527ea95dc4213316b994ef6cb3f402c8cab1556`
- `checksums.check.txt`: successful checksum-index self-check
- `exchange-map.json`: exact original directory/inode-to-archive mapping
- `published-symlink-count-check.txt`: 57 published links
- `leftover-staging-check.txt`: empty
- `df-*` and `inode-*`: raw before/after observations

The first post1 manifest invocation did not descend through a symlink supplied as
its traversal root, so its comparison correctly reported 877,536 missing records.
No source or archive entry changed. The traversal was fixed, rerun, and followed by
the second full pass and the post-staging-cleanup pass; all three use the passing
post manifest SHA above. The initial failure remains documented rather than hidden.

## Recovery

The data remains readable through both the original `/data1/<name>` symlinks and the
disk2 archive. To restore one path as a real `/data1` directory:

1. Stop processes using that exact path and validate the archive against
   `source-manifest.tsv`, its summary, and the saved comparison evidence.
2. Copy the corresponding archive directory into a new real directory on `/data1`
   with `cp -a --reflink=never --parents`.
3. Recompute all regular-file SHA-256 values, file metadata, symlink targets, xattr
   digests, missing/extra records, and hardlink identity.
4. Atomically exchange the verified real directory with the original symlink using
   `renameat2(RENAME_EXCHANGE)`.
5. Remove only the resulting temporary symlink after verification and independently
   accept the restored tree before deleting any archive copy.

Never delete the disk2 archive as part of recovery. `exchange-map.json` contains the
exact source/archive pair and original inode identity.

## Boundaries

- This evidence covers static artifact relocation only; it is not a FUSE, Raft,
  benchmark, RAID, power-loss, or hardware-fault test.
- The archive and source are separate local NVMe/XFS filesystems, not independent
  hosts or object storage.
- The original roots changed type from directories to absolute symlinks. Tools that
  reject symlink roots, use `lstat` as a directory proof, or rely on non-`-L` `find`
  behavior must adapt or target the archive root explicitly.
- `/data1` remains dominated by data that was not authorized for deletion. The
  remaining usage is not evidence of unfinished cleanup of these 57 roots.

Machine-readable summary:
[`data1-relocation-20261123k-summary.json`](data1-relocation-20261123k-summary.json).
