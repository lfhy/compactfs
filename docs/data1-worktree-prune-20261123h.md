# `/data1` stale worktree registry cleanup (2026-11-23, round h)


This round only removed Git's stale worktree registrations. It did not delete, move, or rewrite any `/data1` file or directory, and therefore did not reclaim `/data1` data space.

## Trigger and evidence

The prior round-seven audit found 139 registrations whose gitdir target no longer existed. A fresh dry run still reported exactly 139 entries. The following read-only snapshots and execution logs were saved before/after the operation:

- Evidence root: `/srv/compactfs-xfs/disk4/cpfs-worktree-prune-20261123h.ZivUYI`
- `worktree-list-before.txt`: `abaf50b4bf48a1ec34cabffff77144011dbd55442a1d09ba8f005589e8d720a7`
- `prune-dry-run.txt`: `8e5ab64f9add405eee8d8f01d12f4aa391d6f3b61e2e659260db327b7a6ff3b9`
- `prune-execute.txt`: `8e5ab64f9add405eee8d8f01d12f4aa391d6f3b61e2e659260db327b7a6ff3b9`
- `worktree-list-after.txt`: `bc472ae964413f12b9c0f15df71e32860a40e376d5c0c511f4acdc492d526dd8`
- `SHA256SUMS`: `409f7a3cf088cddd9944696b4c14f9343b3b8b4f2642c1115711124c40b44f8e`

The dry-run and executed removal lists are byte-identical.

## Result

- Registered worktree entries before: 306.
- Stale registrations removed: 139.
- Registered worktree entries after: 167.
- Immediate second dry run: 0 entries.
- Live worktree directories, including all nine still on `/data1`, were left untouched.
- No benchmark, RAID/EC, FUSE, or product process was stopped or started.

This is Git administrative cleanup. Prior measurement of the stale admin metadata was approximately 18,878,464 B on the root filesystem, not `/data1`; it is not a 139-directory data-space reclaim claim.

## Remaining `/data1` boundary

After this cleanup, available space remains dominated by protected user and evidence directories. No new top-level test draft was created after the round-g selection, so the safe-to-archive set remains empty under the existing rule. `datanext2`, `tiered-vgpu`, AI/model data, FPGA sources/bitstreams/reports, media-gateway, active xfstests, `cpfs-xfs`, referenced evidence, and live worktrees remain untouched. Reclaiming any of them requires a separately scoped user decision and per-tree archival/hash validation.
