# HashiCorp Meta/Auth netns evidence at 16ca70f (2026-11-27)

The current HEAD `16ca70f989073dcf9bd0ddc86cd648bf2e10df7a` was rebuilt with
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs`. Binary SHA-256:
`f8b9c302ebbdf9c0180709e3aad1d55215560b00b9babc9cff035955e5490053`.

Both opt-in product gates used isolated directories under
`/srv/compactfs-xfs/disk4` and cleaned their owned processes, namespaces, bridge,
and files. No `/data1` path was used.

| Gate | Command | Result | Elapsed |
| --- | --- | --- | ---: |
| Meta HashiCorp | `COMPACTFS_META_HASHICORP_NETNS=1 ... go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$'` | PASS | 15.66 s |
| Auth HashiCorp | `COMPACTFS_AUTH_HASHICORP_NETNS=1 ... go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$'` | PASS | 6.60 s |

The Meta gate exercised real three-voter veth isolation, majority commit,
minority mutation rejection, replacement leadership, paused writer fencing,
and restart catch-up. The Auth gate exercised its three-process majority and
isolation path. These are same-host Linux namespace/process results; they do
not qualify cross-physical-host networking, physical power loss, the default
HashiCorp engine switch, or native/WAL migration.
