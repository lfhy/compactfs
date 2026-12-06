# Current-head Auth response-aware target-stop netns rerun (2026-12-06)

Source HEAD: `656f63fc` (`fix(cluster): queue target stop response before cancel`).
The opt-in gate launched pure-Go `compactfs auth` product binaries in owned
Linux namespaces below `/srv/compactfs-xfs/disk4` and drove the authenticated
target-stop supervisor through the CLI lifecycle bridge.

```text
normal binary SHA-256:
b178c7f6621420404a40fbfdbf02356e1d3a6ec2c878e8d4cd70a0aff0cad18d
normal product netns: PASS 4.456s

race binary SHA-256:
3a4c62b737200022084eba43f40a64340be766bac8aa1dd2975412dccf3f9736
race product netns: PASS 10.502s
```

The run covers quorum/minority rejection, replacement and stale-writer checks,
restart catch-up, authenticated target-stop acceptance, response queueing,
classified duplicate cancellation, process wait and canonical completion
publication. It is same-host evidence only; target inventory, Authority
End/quarantine, cross-host transport, physical power loss and formal
performance remain open.
