# HashiCorp pre-start exact-retry durability (2026-12-06)

`publishHashiCorpPreStartFile` now treats an exact existing marker as a
durability retry: it reads through the bounded descriptor-backed regular-file
helper and syncs the containing directory before returning success. The
`os.Link` loser path does the same after observing the winner's identical
bytes. This closes the concurrent no-replace window where a retry could return
before the winner's parent-directory `fsync`.

The change keeps no-replace semantics, bounded reads, symlink rejection and
the existing file/parent sync boundary. A changed existing marker still
returns the caller's fork error. A 16-publisher real concurrent marker test
passes under normal and race builds; the fixture is isolated under
`/srv/compactfs-xfs/disk4`.
