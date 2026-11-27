# Raft append previous-term lookup reuse (2026-11-27)

An append handler first builds its response, which reads the current committed
term. When `PrevLogIndex` is that same committed index, the old path opened the
WAL a second time to validate the previous term. The handler now carries a
success flag from the first lookup and reuses the term only for that exact
index. A lookup error forces the original second `termAtLocked` path, so a
corrupt committed entry still fails closed.

The optimization does not apply when `PrevLogIndex` differs from the commit
index. It changes no checksum, quorum, sync, apply, response, or WAL format
semantics. The regression covers both unchanged-commit append success and a
corrupted committed entry that must still return an error and mark the node
unready. This is a local duplicate-read reduction; no end-to-end throughput
claim is made.
