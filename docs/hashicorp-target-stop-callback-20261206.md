# HashiCorp target stop callback composition (2026-12-06)

`HashiCorpTargetStopHandlerWithCallback` adds a narrow composition hook to the
authenticated target stop protocol. After strict marker, digest, member and
principal validation succeeds, the handler invokes a caller-owned callback
with the exact request. The callback is expected to enqueue a bounded signal
and return; it must not cancel/wait for the current RPC or publish completion
evidence. A callback error returns `unavailable`, so a full queue cannot be
reported as Accepted.

The existing `HashiCorpTargetStopHandler` remains unchanged and has no
callback. This commit only supplies the protocol hook and its unit regression;
Meta/Auth mux and `Run` lifecycle wiring are intentionally still open because
that wiring must provide an explicit target path/member identity and a
supervisor-owned cancellation channel. No product Stop/Wait/readback or
cross-host/power-loss qualification is claimed.
