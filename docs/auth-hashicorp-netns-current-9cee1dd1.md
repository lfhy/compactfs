# Auth HashiCorp network isolation at `9cee1dd1`

The current product binary was rerun after the large-frame RPC authenticator
change with the existing opt-in Linux network gate. Both runs used only owned
directories under `/srv/compactfs-xfs/disk4`:

```text
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-netns-tmp \
  COMPACTFS_AUTH_HASHICORP_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_KEEP=1 \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v

CGO_ENABLED=1 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-netns-race-tmp \
  COMPACTFS_AUTH_HASHICORP_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_KEEP=1 \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

Normal completed in 5.251s and race in 4.872s. Each run started three real
AuthServer processes in test-owned namespaces, isolated veth traffic, checked
majority commit and no-majority refusal, elected a replacement, rejected the
old leader's stale write, and checked restart catch-up. The retained roots are
`compactfs-auth-hashicorp-netns-641538797` and
`compactfs-auth-hashicorp-netns-2369860311`. The pure-Go product ELF used by
the preceding build has SHA-256
`79a1b4e73fe38c505ab92cfcdbc2a6f97734d334eae045a3b8c651345439e98f`.

This is same-host Linux namespace/veth evidence. It does not qualify
cross-physical-host networking, power loss, the HashiCorp WAL/native migration
executor, operator drain/fence, or formal throughput.
