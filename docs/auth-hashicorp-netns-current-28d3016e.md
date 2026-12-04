# Auth HashiCorp network isolation at `28d3016e`

After the small-frame RPC authenticator follow-up, the existing real
three-process Auth HashiCorp namespace/veth gate was rerun with:

```text
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-netns-tmp2 \
  COMPACTFS_AUTH_HASHICORP_NETNS=1 CPFS_AUTH_HASHICORP_NETNS_KEEP=1 \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v

CGO_ENABLED=1 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-netns-race-tmp2 \
  COMPACTFS_AUTH_HASHICORP_NETNS=1 CPFS_AUTH_HASHICORP_NETNS_KEEP=1 \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

Normal completed in 5.834s and race in 4.930s. The runs covered majority
commit, no-majority refusal, replacement election, stale write rejection, and
restart catch-up. Retained roots are
`compactfs-auth-hashicorp-netns-1258074960` and
`compactfs-auth-hashicorp-netns-2355990260`. The pure-Go ELF built from this
tree is SHA-256
`646fffe341d4851ac8ef81f8cf20852f2c7af5f20b177bf63f1742ea157cc9ec`.

This remains same-host Linux evidence. It does not qualify cross-host
networking, physical power loss, WAL/native migration, operator drain/fence,
started rollback, or formal throughput.
