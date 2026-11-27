# HashiCorp Meta/Auth netns evidence at `8d619a6`

2026-11-27 the clean `8d619a6` source was rebuilt with pure Go and race
products and rerun through the real same-host Linux network namespace gates.
All work roots were under `/srv/compactfs-xfs/disk4`; no `/data1` path was
used.

| service | mode | command result |
| --- | --- | --- |
| Meta + RF3 Data | normal product | `COMPACTFS_META_HASHICORP_NETNS=1 ... CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=15m`: PASS, 19.377s |
| Meta + RF3 Data | race product + race harness | `COMPACTFS_META_HASHICORP_NETNS=1 ... CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=20m`: PASS, 25.318s |
| Auth | normal product | `COMPACTFS_AUTH_HASHICORP_NETNS=1 ... CGO_ENABLED=0 GOWORK=off go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=15m`: PASS, 5.371s |
| Auth | race product + race harness | `COMPACTFS_AUTH_HASHICORP_NETNS=1 ... CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=20m`: PASS, 7.160s |

The pure product SHA-256 is
`b560fe0d0dcc9a2038cefba0bbc221829637f049a690136ed718e056b8d5084a`; the
race product SHA-256 is
`e062f70d95c9cba9158f4f06c750c4f046b989cdbcb9005a9cafaa98f5558219`.

The gates cover real three-process majority commit, veth isolation, minority
mutation rejection, replacement election, and restart/catch-up. They are
same-host Linux namespace evidence only. They do not qualify cross-physical-
host networking, physical power loss, shared-block fencing, native/WAL
conversion, or the production default engine switch.
