# Weighted Meta live stale-leader gate (2026-12-02)

HEAD `814bfaea` keeps the old weighted Meta leader process alive after its
majority is isolated.  A replacement leader commits a file, the old leader's
veth is restored, and an authenticated `CreateData` sent to the old endpoint
must be rejected.  The old process must not advance `Last`, `Committed`, or
`Applied` beyond the replacement cut before it catches up.  The original
SIGKILL/reopen and two-file readback checks remain in the same test.

The source change is in
[`cmd/server/meta_weighted_network_netns_linux_test.go`](../cmd/server/meta_weighted_network_netns_linux_test.go).
It changes only the opt-in Linux product-process test; no RPC, volume format,
or default engine behavior changes.

The private pre-cherry-pick product run passed in 11.990 s and the race
product/harness run passed in 26.328 s.  After cherry-pick, the main checkout
passed `go test ./cmd/server` in 32.544 s and `go test -race ./cmd/server` in
41.946 s.  The full pure-Go repository test passed in 1.805 s.  Main-tree
artifacts are retained outside git on disk4:

* normal server log SHA-256
  `e0f20af1582d43b2d4ca7014123087dc3136450c0f0223c27e652e1ec4cae609`;
* race server log SHA-256
  `289f72e6a026a5c8dcb88687751d104010df1a4844a93a92b96dd6efd4d61cab`;
* full repository log SHA-256
  `d79c3f55299949daecf2bc0730b529c49c04eaea2a4252dfd8bb0f526a276bd8`;
* product binary, vet log, and raw logs are under
  `/srv/compactfs-xfs/disk4/` and are not repository data.

This is same-host Linux `netns`/veth evidence.  It does not qualify
cross-physical-host partitions, operator fencing, weighted-to-HashiCorp WAL or
native conversion, or physical power loss.
