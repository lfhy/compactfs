# Started-rollback CLI validation order (2026-12-07)

`validateStartedRollbackCLI` now checks required started-rollback paths in one
explicit order instead of ranging over a Go map. Missing-input diagnostics are
therefore deterministic for operators and tests; no rollout state, wire
protocol, confirmation boundary, or lifecycle callback changed.

The regression calls the empty validator repeatedly and requires `state` to be
reported first. Focused normal/race tests and the full repository gates pass.
This is input-diagnostic hardening only; it does not qualify owner/target
lifecycle, Authority End/quarantine, cross-host networking, power-loss
recovery, or formal performance.
