# `/data1` six registered-worktree recovery archive — 2026-11-23

Status: **COMPLETE for the six exact roots supplied by the user**. All six source roots and their Git admin directories are absent; the archive and recovery copy remain as data owners. No Git commit was created.

## Scope and ownership

- Archive: `/srv/compactfs-xfs/disk4/data1-six-worktrees-20261123T123733Z.5_xa4wrr` (mode `0700`).
- Restore exercise: `/srv/compactfs-xfs/disk4/data1-six-worktrees-20261123T123733Z.restore-3yxqa2r9`.
- Only the six exact registered worktree roots below were copied, rechecked, and removed. No recursive `/data1` inventory was performed.
- Parent run roots, sibling logs, reports, and all other `/data1` data were not modified.
- The archive and restore copy are the surviving data owners and must not be deleted.

## Audit method

- Source directories and files were traversed with `O_NOFOLLOW` and opened with `O_NOATIME`.
- Dirty state was derived from `git ls-files --stage`, `git diff-index --cached`, and independent Git-blob SHA-1 hashing of every indexed regular file. This avoided a content-reading `git status`.
- Each file was hashed with SHA-256 while copied. Archive and recovery payloads were independently read back and checked for size, SHA-256, mode, UID, GID, mtime, and xattrs.
- No worktree contained a symlink, hardlink group, special file, or xattr.
- Each worktree `.git` pointer and its exact Git admin directory were preserved.
- `provenance/all-six-heads.bundle` was created from the repository with `--all`; `git bundle verify` returned 0 and reported complete history.

## Per-worktree disposition

“Dirty” includes staged changes, unstaged content changes, or untracked files. Manifest counts include the root directory itself.

| Source root | HEAD | State | Files | Subdirs | Logical bytes | Allocated bytes | Source manifest SHA-256 | Git admin manifest SHA-256 |
|---|---|---:|---:|---:|---:|---:|---|---|
| `/data1/compactfs-history-noreplace-x55rn5f8/tree` | `81f5a149813aa2484f415bc7ef3cf73466223a0b` | dirty: 5 staged changes | 954 | 66 | 9,462,553 | 11,603,968 | `3a71482919667248d1118a40f734aff603f389c6e83ee4768f5845a8e6d2c0a7` | `1d1e3bfad7ac8d0de34034c47fa92712ce8e59c4f22984df80c8567ab9166e20` |
| `/data1/compactfs-meta-lock-audit-nmfqmf7o/worktree` | `738a4f5458ee711b2c12f6d6682c417e5e5c48f2` | dirty: 6 unstaged changes, 1 staged addition | 892 | 66 | 9,021,058 | 11,014,144 | `f12c79a5d19e3a4b05535bf1fe7ba72299c36f2320132379d06b772bd5712852` | `79f24a7f0d92d39aa5a1614b466c5d2781bce77f9d8d03287857f546d98689a1` |
| `/data1/cpfs-mw-clean-446c27b` | `446c27b38f5b1e137ecf0a6ddac010885101a358` | tracked clean; 3 untracked files | 1,774 | 105 | 78,078,042 | 82,046,976 | `0360f52cb0803f967f4578b5cc6a724ad315e4952da2eb7531155a26b96f8d0e` | `63b6f626c89f8a0b4af672ecf787c976d0fee599d794422714e25c803c9baa3d` |
| `/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi/src` | `bd7d4b673c5e72c30da56c47dcdb435e477bf8cf` | tracked clean; 1 untracked file | 1,784 | 105 | 78,382,477 | 82,358,272 | `31e5ea6dac1fd566de2acc60335f21811eab4996ba814edcc273cd46da1ff21a` | `cfdd41206fff8f76bd558f6f4dcf2f0e6cf7b33ac5f457ab0fdc1443d28897aa` |
| `/data1/cpfs-mw-evidence-dca050b-6f82NH/src` | `dca050bfbf879c5a45f38af9dd3c33eca5c5402f` | tracked clean; 1 untracked file | 1,807 | 107 | 78,965,272 | 83,009,536 | `cc04f48bf3f855483ac19aae2a9d08dcd96a9594ae48aab2fb3107f96f9ed427` | `f6ccc0927f45cd98652f8fb322f8c90b04818c76ad2d9483acb728ee4730505b` |
| `/data1/spdk-go-opt-_4c4x7zb/baseline-src` | `4746ce34bfd0f00a2b94c73e8859533aefb09583` | clean | 866 | 68 | 8,549,408 | 10,469,376 | `8b47d5da3e68de9e8084a9b402349d9df85b3d58b387f8c55657a466f79bd508` | `e7596165ccb1ba490f3de5ee28fb41cbb013783dc37de89027865b970c21f837` |

### Dirty payload notes

- `compactfs-history-noreplace-x55rn5f8/tree`: staged `codemap/flows.md`, `docs/rename-flags.md`, `fs/core/AGENTS.md`, added `fs/core/history_noreplace_test.go`, and `fs/core/links.go`.
- `compactfs-meta-lock-audit-nmfqmf7o/worktree`: unstaged `codemap/flows.md`, `fs/meta/AGENTS.md`, `fs/meta/attributes.go`, `fs/meta/punch.go`, `fs/meta/reader_progress_test.go`, `fs/meta/store.go`; staged addition `fs/meta/reader_progress_test.go`.
- `cpfs-mw-clean-446c27b`: untracked `bin/compactfs`, `scripts/benchmark-multiwriter-client.go`, and `scripts/benchmark-multiwriter.py`.
- `cpfs-mw-evidence-bd7d4b6-Uh5vCi/src`: untracked `bin/compactfs`.
- `cpfs-mw-evidence-dca050b-6f82NH/src`: untracked `bin/compactfs`.

Every content item above, including the binaries and staged index, is present in `payload/` and `provenance/git-admin/`.

## Archive verification

- Payload checksum count: **8,077/8,077 OK** (`SHA256SUMS.payload`).
- Complete archive checksum count: **8,136/8,136 OK** (`SHA256SUMS`). Independent post-run recheck counted 8,136 entries after the final source-manifest records and verified all of them; `provenance/CLEANUP-RESULT.json` records the earlier 8,132-entry snapshot taken before those final four archive records were appended. No checksum mismatches or missing archived files were observed.
- Recovery checksum count: **8,077/8,077 OK** (`SHA256SUMS.restore`).
- Source-to-archive and archive-to-restore size, SHA-256, mode, UID, GID, mtime, and xattr comparisons: **all PASS**, zero mismatches.
- Pre-delete source recheck: root device/inode/mode/UID/GID/mtime identity matched; full manifest SHA and metadata recheck passed for all six.

Key archive hashes:

| Artifact | SHA-256 |
|---|---|
| `SHA256SUMS` | `1fa954cdf3ee1cee1b76aac32e62fe029a6bbf70955b92c69a0e72d73cf6c15f` |
| `ARCHIVE-MANIFEST.json` | `70500b05ff17e97d5673d5dcfcfbc89541aa867900a17e85825eabb3cfdfff18` |
| `SHA256SUMS.payload` | `5dca17dd337f99064e5703a5d53fe8162c8764b4413f194e4448fbff19c69e8f` |
| `provenance/CLEANUP-RESULT.json` | `7dd14314b943da80d5a9b0adb231cd766bdc6c33270e1cceddb6fd7f9a38127a` |
| `provenance/POST-DELETE-VERIFICATION.json` | `c6a5a8a4a1063c0d2d3c71220f8940b47df931c551dc1dd7854fd982f5117056` |
| `provenance/preflight.json` | `457ef8d4c8fd34c31f1e0e29b682cdb02bcdbb59d5465de14f27259dfc71778f` |
| `provenance/recovery-exercise.json` | `67ef153a08278a586c79f46210f2fc8d5264de631da5696b5971424bb3654349` |
| `provenance/all-six-heads.bundle` | `ede442c7dee92a1dca5ef7cc5d4abb97a1d79235aab2b90a49dac8bd71e5442b` |
| Restore `SHA256SUMS.restore` | `1c29ddfb1388e51c7aa505cd696c62eaf69b9383cd4fe1fc3e5cc0241581cc39` |

## Repository documentation references found before deletion

These are historical references; they were not edited during this cleanup. They now point at archived source locations rather than surviving live roots.

- `docs/metadata-reader-progress-20261111.json` → the meta-lock worktree.
- `docs/data1-next-cleanup-audit-20261123.md` → `cpfs-mw-clean-446c27b`.
- `docs/multiwriter-evidence-bd7d4b6-qualification.md` → the `bd7d4b6` source worktree.
- `docs/multiwriter-cap1m-dca050b-qualification.md` → the `dca050b` source worktree and binary.
- No direct exact-root reference was found for the history or SPDK worktree; enclosing run roots may still appear in historical audit text.

## Activity and deletion

- Preflight and post-delete targeted scans found **0** matching processes, **0** open-FD references, **0** mount references, and **0** ports associated with the six roots. Focused scans covered cwd/root/exe, FDs, maps, environment matches, exact mountinfo entries, and socket FDs of matching PIDs. No argv was printed.
- All six were still detached and registered at the audited HEADs immediately before removal; none had a Git admin `locked` file.
- Each exact root was released with:

```text
git -C /root/compactfs worktree remove --force <exact-source-root>
```

- All six commands returned 0. No `rm -rf` or broad `/data1` traversal was used.
- All six source roots: **ABSENT**.
- All six Git admin directories: **ABSENT**.
- Exact registered worktrees remaining: **0**.
- Main worktree `/root/compactfs` remains present.
- Other worktrees remain registered: typed scan reports **170 total** remaining, none among the six targets.

## Filesystem accounting

Observed `/data1` values:

| Metric | Before | After | Delta |
|---|---:|---:|---:|
| Used bytes | 2,281,361,911,808 | 2,281,070,055,424 | **-291,856,384** |
| Available bytes | 1,557,518,483,456 | 1,557,810,339,840 | **+291,856,384** |
| Used inodes | 322,000 | 313,400 | **-8,600** |

The source payload contains 8,077 regular files and 517 subdirectories; its manifest has 10,594 entries excluding six root-directory records, 262,458,810 logical bytes, and 280,502,272 allocated source bytes. The remaining `df` delta includes directory blocks and XFS allocation effects.

`/srv/compactfs-xfs/disk4` used bytes changed from `590,105,137,152` to `590,694,658,048` (**+589,520,896**) because the archive and recovery exercise are retained. This is a recoverable cross-filesystem relocation, not physical erasure.

## Failures, skips, and limits

- No final target was skipped.
- Two pre-verification staging attempts were abandoned before any source deletion and their exact private staging roots were removed: the first hit an internal copier false positive on directory link counts; the second used `git bundle create` without `--all` and refused an empty bundle. Full details are in `provenance/CLEANUP-RESULT.json`.
- The matching-PID/port result only covers sockets reachable through FDs found in the current mount namespace. The activity scan cannot prove absence of another namespace, a non-main-thread private FD, an unlinked outside hardlink, or a reference created after the final check.
- No source symlinks, hardlinks, special files, or xattrs existed in the final six roots.
- Atime was not restored or evaluated as a preserved field; content reads used `O_NOATIME`, but this report does not claim a global no-atime audit.
- The archive and restore copy are recoverable evidence and must not be deleted.
