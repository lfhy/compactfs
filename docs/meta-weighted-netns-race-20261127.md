# Weighted Meta netns race product gate (2026-11-27)

A separate race product binary was built with
`CGO_ENABLED=1 GOWORK=off go build -race -trimpath`. Its SHA-256 is
`a720923fa7c9e8734b65868cb83155a4628a43b25c461651839c8b2af8fc3c3` and it was
written under `/srv/compactfs-xfs/disk4`.

With that binary, `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server
-run '^TestMetaWeightedNetworkIsolationNetNS$' -count=1` passed in 37.51 seconds.
The gate used the same real same-host veth/netns majority-loss, replacement,
and rejoin sequence as the normal run. It is race evidence for the product
binary on this host only; it does not qualify cross-host networking or power
loss.
