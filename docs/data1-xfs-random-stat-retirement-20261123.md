# `/data1/xfs-random-stat` recoverable retirement (2026-11-23)

This cleanup removed one exact, regenerable benchmark tree from `/data1` after the
second artifact-relocation audit found no other safe large candidate. It is a
cross-filesystem move to a unique disk4 archive, not an irreversible deletion.

## Candidate and proof

- Source: `/data1/xfs-random-stat`
- Archive:
  `/srv/compactfs-xfs/disk4/data1-xfs-random-stat-retired-20261123-qM6I07Lk/xfs-random-stat`
- Generator retained: `/data1/statbench.go`, SHA-256
  `4f67f9a69e9f9e3193fb46a5b2f8121c4c1c2afda1da79f9415f74f18486f88f`
- Composition immediately before the move:
  - 100,000 regular files, `f000000` through `f099999`
  - 0 child directories
  - 0 symlinks
  - 0 non-empty files
  - no hardlink groups
- The tree was not referenced by the current repository or an existing worktree.
- An independent `/proc` scan found no cwd/root/exe/fd/maps references.
- It contained no nested mount and was not inside a protected user, AI, FPGA,
  `datanext2`, `tiered-vgpu`, xfstests, or CompactFS evidence path.
- Rebuild command:
  `go run /data1/statbench.go -root /data1/xfs-random-stat -n 100000 -create`

## Execution and observed result

The exact source directory was moved with:

```bash
mv -- /data1/xfs-random-stat \
  /srv/compactfs-xfs/disk4/data1-xfs-random-stat-retired-20261123-qM6I07Lk/xfs-random-stat
```

Post-move verification found the original path absent and the archive containing all
100,000 regular empty files, with zero child directories, symlinks, or non-empty
files. Archive `du -sB1` is 3,887,104 B.

| `/data1` metric | Before | After | Delta |
| --- | ---: | ---: | ---: |
| Used bytes | 2,287,352,426,496 | 2,287,297,314,816 | **-55,111,680** |
| Used inodes | 454,488 | 354,487 | **-100,001** |
| Available bytes | 1,551,527,968,768 | 1,551,583,080,448 | **+55,111,680** |

The byte release is much larger than the archive payload because the removed tree had
100,000 XFS inode-directory records. The archive still consumes disk4 and its own
inodes; this is a relocation, not physical erasure.

## Boundary

This item only reduces test-created inode clutter. The approximately 2.287 TB still
used by `/data1` is predominantly protected data. The 57 disk2 symlinks and their
disk2 archive, the earlier disk1 archive, G-MF, user/AI/FPGA data, `datanext2`,
`tiered-vgpu`, registered worktrees, and CompactFS evidence were not touched.
