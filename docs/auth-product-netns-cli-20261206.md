# Auth product CLI netns gate (2026-12-06)

`TestAuthHashiCorpNetworkIsolationProductNetNS` is an opt-in boundary that
launches an explicitly supplied, externally built `compactfs auth` binary in
each owned Linux namespace. It reuses the real Auth HashiCorp three-member
quorum, minority rejection, replacement/stale-writer, restart catch-up and
authenticated target-stop RPC assertions. The default helper test remains a
separate AuthServer.Run diagnostic.

Pre-commit runs used only `/srv/compactfs-xfs/disk4`:

```text
CGO_ENABLED=0 GOWORK=off go build -trimpath -o .../compactfs-auth-netns .
product netns normal: PASS 5.006s
CGO_ENABLED=1 GOWORK=off go build -race -trimpath -o .../compactfs-auth-netns-race .
product netns race: PASS 9.611s
```

The normal and race ELF SHA-256 values were `18fb0feeaa1772ec2054439a761ccd9c30f5ff5b3658a79f512fbdb3cba4f7f9` and
`9fc404c33f38c7dd0fff74eca6f873daedf01371641489d2f5c58deceb171caf`.
This is same-host namespace/process evidence only; it does not qualify
cross-host transport, physical power loss, formal performance, or the
Authority End/quarantine production lifecycle.
