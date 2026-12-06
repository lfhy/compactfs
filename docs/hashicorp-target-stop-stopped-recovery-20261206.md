# Target-stop stopped recovery without a live target callback (2026-12-06)

`HashiCorpTargetStopSupervisor.Run` now checks an existing target-owned stopped
marker before requiring caller-owned Cancel/Wait callbacks. A valid marker
allows inventory and completion assembly when the target process and RPC are
already gone. The supervisor rereads the accepted marker and compares its
canonical SHA-256 and request binding; accepted-only, malformed, forked or
mismatched state fails closed without redialing the target.

A first-time request still requires both Cancel and Wait callbacks and follows
the existing accepted → cancel → wait → inventory → completion sequence.
Inventory and completion remain caller-owned evidence; this does not add
Authority End/quarantine, serving, cross-host or power-loss guarantees.
