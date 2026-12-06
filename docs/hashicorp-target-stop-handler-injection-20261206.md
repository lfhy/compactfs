# HashiCorp target stop handler injection (2026-12-06)

`MetaServer.TargetStopHandler` and `AuthServer.TargetStopHandler` now provide
an explicit assembly seam for the authenticated target-stop route. `Run`
passes the optional handler into the existing migration-admin mux; a nil
handler keeps the route fail-closed with `unavailable`. This lets an external
supervisor supply a bounded callback without putting cancel/wait logic inside
the RPC handler.

The fields do not create a default handler, cancel a service, wait for `Run`,
collect inventory, end the Authority operation or authorize serving. Product
deployments must provide the exact marker/member-bound handler and own the
supervisor lifecycle separately. No cross-host, power-loss or formal
performance qualification is claimed.
