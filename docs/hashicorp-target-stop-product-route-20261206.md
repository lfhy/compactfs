# HashiCorp target stop product route boundary (2026-12-06)

Meta/Auth migration-admin dispatch now recognizes
`authority.hashicorp.target.stop` and accepts an optional target-stop handler
when the product assembly has an external supervisor. Without that handler,
the route fails closed with `unavailable`; it cannot accidentally acknowledge
a stop request using the legacy Authority migration handler. Auth's control
server also classifies the method as admin migration traffic before its normal
metadata-role branch.

The product `Run` methods do not create an implicit callback that cancels
their own lifetime. A future assembly must provide the exact target marker
path/member identity and a bounded callback-owned supervisor channel; the RPC
handler may only enqueue and return. This step therefore adds route seams and
negative/forwarding tests, not Stop/Wait/readback, Authority End or serving
authorization. Cross-host, power-loss and formal performance remain open.
