# HashiCorp materializer stable-FD source copy

`copyHashiCorpStateTree` now opens each source regular file with the Authority bounded descriptor helper before copying it into a fresh member staging directory. Linux rejects a final symlink with `O_NOFOLLOW`; the copy verifies the source size against bytes copied, preserves the 16 GiB aggregate limit, syncs the destination file, and then keeps the existing directory sync and rename flow.

This closes a local source-path replacement window during offline materialization. It does not create or convert a Raft WAL, provide a cross-directory transaction, fence writers, transfer across hosts, or prove physical power-loss recovery.
