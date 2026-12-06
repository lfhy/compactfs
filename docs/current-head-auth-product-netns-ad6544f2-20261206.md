# Current-head Auth product CLI netns rerun (2026-12-06)

Source HEAD: `ad6544f2` (`test(auth): add product CLI netns gate`). The gate
launched the pure-Go `compactfs auth` binary, not the test helper, in three
owned Linux namespaces. All roots were below `/srv/compactfs-xfs/disk4`; no
`/data1`, user service or other worktree was touched.

```text
normal binary SHA-256:
74b1fc65955d2120c9eabeb1d005947a36b4bf4ecdb20584bc3f99f5e41ab44c
normal product netns: PASS 5.362s

race binary SHA-256:
31640a7a12312b0f8bf8a73b041e37ddc942f3f4e4da250ca02a7d64eaba9635
race product netns: PASS 8.821s
```

The run covers Auth quorum/minority rejection, replacement and stale-writer
checks, restart catch-up, authenticated target-stop acceptance and target Run
return through the CLI's lifecycle bridge. It is same-host network/process
evidence only; Authority End/quarantine, cross-host transport, physical
power loss and formal performance remain open.
