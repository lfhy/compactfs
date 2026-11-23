# `/data1` A+B conservative cleanup (2026-11-23, round m)

## Outcome

Eleven explicitly reviewed top-level objects were copied to a new archive on
disk4, synced, hash-verified, and only then removed from `/data1` with exact
per-file `unlink` and per-owned-directory `rmdir`.

- Archive: `/srv/compactfs-xfs/disk4/data1-safe-ab-20261123m.3nYyzuIv`
- 7 Git-recoverable regular files and 4 orphan-looking CompactFS profiles
- 13 regular files, 2 profile directories, 15 directory entries total
- 108,832 logical file bytes; 126,976 B source allocation by `du`
- 0 symlinks and 0 hard-linked files in scope
- Payload SHA-256: 13/13 OK before and after deletion
- Source absence: 11/11 roots absent
- `checksums.sha256`: 76/76 OK
- `/data1` used: `2,286,746,750,976 -> 2,286,746,558,464 B`, a 192,512 B
  observed decrease
- `/data1` inode use: `350,464 -> 350,449`, 15 fewer

This is a recoverable cross-filesystem relocation, not physical erasure. The
archive remains the current data owner and must not be deleted as cleanup.

## Processed roots

The seven A-level files are ordinary files with `nlink=1`; their contents are
also recoverable from Git history:

| Original relative path | Bytes | Git recovery |
| --- | ---: | --- |
| `directory_mount_linux_test.go.cpfs-backup` | 3,909 | `5688691c:export/fuse/directory_mount_linux_test.go` |
| `directory_mount_linux_test.go.prefetch-backup` | 3,909 | same as above |
| `compactfs-directory-test-10k.go` | 3,909 | same as above |
| `compactfs-opendir-fastpath-test.go` | 3,909 | same as above |
| `compactfs-sortnodes-directory-test.go` | 3,909 | same as above |
| `fusefd_linux.go.reader-backup` | 1,081 | `bcdb0af3:third_party/go-fuse/fuse/fusefd_linux.go` |
| `store.go.bbolt-candidate-base-1794775596833405918` | 48,550 | `16246b55:fs/meta/store.go` |

The B-level profiles have no Git copy; recovery depends on the new archive or
regeneration:

- `meta-bbolt-profile-1794775500457263152/{cpu.pprof,mem.pprof}`
- `meta-bbolt-profile-1794775509167384603/{cpu.pprof,mem.pprof}`
- `current-profile-readdir.pprof`
- `current-profile-readdir-stat.pprof`

All paths were directly under `/data1/`. Exact pre-copy and removal lists live
under `evidence/selected-paths.txt` and `evidence/removed-paths.txt` in the
archive.

## Safety gates

Before copying, the operation confirmed:

- each A file was regular, non-symlink, `nlink=1`, and matched its recorded Git
  blob
- each B root was a real directory with only ordinary `nlink=1` profile files
- no hard-linked file, symlink, or nonregular child was in scope
- `fuser` and `/proc/*/{fd,cwd,exe,maps}` found no reference
- no candidate path overlapped a registered worktree
- `/data1` (`/dev/nvme3n1`) and disk4 (`/dev/nvme0n1`) were distinct XFS mounts

After copying and `sync -f`, SHA-256, size, mode, mtime, UID and GID were
compared for every file; directory mode, UID, GID, mtime and nlink were also
checked. Directory `st_size` differed by filesystem representation only and was
normalized in the comparison manifest. The payload was 13/13 before deletion.
Reference, mount, worktree and archive-hash gates were rerun immediately before
unlink.

Deletion used only exact `unlink -- <path>` calls and exact `rmdir -- <path>`
for the two now-empty profile directories. There was no `rm`, `rm -rf`,
`find -delete`, wildcard deletion, recursive source directory removal, source
`chmod`, or source write. `delete-failures.txt` is empty.

## Archive evidence

The archive contains `REPORT.md`, `COMMANDS.md`, `SUMMARY.json`,
`checksums.sha256`, source/payload manifests, reference scans, deletion records,
and restore scripts. Key hashes:

- `checksums.sha256`: `7c5947ee336b4646a9a773248d9547d8e897882e344cadf54a41c4cbe41b0e28`
- `SUMMARY.json`: `f4975b168dc43cd183859a17f3021bdcd77b906d22b608aeccc840066f8675e1`
- `REPORT.md`: `2bc8ef2b395bf9ceba064c16f04d2c92afddb9eb7f767f619aa3b854d49c9712`
- `payload-SHA256SUMS`: `232e76eca353cdb6e2ce116b12e7a503196af961480b68b31a28db03fb1a699d`
- `removed-paths.txt`: `996c12a2bd34b5298fae4a22d5cec7e5a9487e1f954c8c615d484b713bdff19a`
- `RESTORE.sh`: `1fff779ab0efef21af8b4e8a6210efeebae07c036fb71b97a1ad148258ea3d6c`
- `VERIFY_RESTORE.sh`: `dc8330326b11086b197f7f1dd00cb1195b1c0351ea812402e95383159cdfd630`

The archive's logical size grew after report and checksum generation; payload
hashes, not archive totals, are the content-identity authority.

## Recovery

Stop anything that could use the original paths, then run:

```bash
/srv/compactfs-xfs/disk4/data1-safe-ab-20261123m.3nYyzuIv/RESTORE.sh
/srv/compactfs-xfs/disk4/data1-safe-ab-20261123m.3nYyzuIv/VERIFY_RESTORE.sh
```

`RESTORE.sh` refuses to overwrite an existing `/data1` path. The seven A files
also remain recoverable from the Git commits above.

## Boundary and evidence anomaly

This operation did not touch `datanext2-s3-2t-20261118`, `tiered-vgpu`, models,
AI/checkpoint data, FPGA/Vivado/XDMA/qz01/Vitis data, `cpfs-xfs`, xfstests,
Multi-Writer evidence, any of the nine registered `/data1` worktrees, existing
disk1/disk2/disk4 archives, or the active formal benchmark on disk1.

One auxiliary manifest command was initially scoped to all of `/data1`. It was
detected and stopped; it only read `/data1` and wrote an archive evidence file.
No source write or deletion depended on it. The evidence file was rebuilt from
the independent selected-root manifest and all final gates were rerun after the
process exited.

The remaining 2.286 TB used on `/data1` is not an unreviewed cleanup backlog.
The latest read-only audit found no new large automatic-safe candidates; its
major consumers are protected active/user data. Expanding into those paths
requires explicit scope approval and a separate per-root archive migration.

