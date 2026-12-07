# Same-host netns leader census (2026-12-07)

The Linux network test helpers now collect every reachable Meta/Auth `/replicaz`
status before returning a leader. A census records unreachable or intentionally
excluded members, rejects more than one `Active && Ready && Role=leader`, and
requires reachable members to report the same non-zero `Term` and `LeaderID`
with the leader identifying itself. The Auth helper now retains the role,
readiness, active, term, node and leader fields that `/replicaz` already
publishes; no production endpoint or protocol changed.

The focused census tests cover a consistent leader/follower view, two active
leaders, term mismatch, retained unreachable/excluded members, and reachable
Meta/Auth members whose `/replicaz` returns HTTP 503 with valid not-ready JSON.
Those members remain in the census and are not mistaken for a network failure.
Normal and race package tests pass with the opt-in netns gates unconfigured, so the real
namespace gates were not run in this change. The helper remains same-host
evidence only; this does not qualify cross-host networking, physical power
loss, or formal performance.

Affected test-only paths:

- `cmd/server/meta_restart_install_process_test.go`
- `cmd/server/meta_network_partition_process_test.go`
- `cmd/server/meta_runtime_leader_census_test.go`
- `cmd/auth/hashicorp_network_netns_linux_test.go`
- `cmd/auth/hashicorp_network_netns_census_test.go`
