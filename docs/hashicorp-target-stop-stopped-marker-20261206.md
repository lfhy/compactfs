# HashiCorp target-stop stopped marker (2026-12-06)

The target-owned lifecycle bridge now has an additive
`RunWithHashiCorpTargetStopResponseAndStopped` entry point. After an accepted
request has canceled the target owner, the same target runner returns cleanly,
and the cancellation watcher has joined, the bridge invokes a caller-owned
publisher. Meta and Auth product command assembly use it to publish the
versioned `hashicorp-target-stop-stopped.json` marker under the exact Authority
member directory. No marker is published when no request was accepted, the
runner returns an error, or publishing fails.

The marker binds the exact accepted-marker digest, intent path/SHA, member,
caller, acceptance time and stopped time. Canonical no-replace publication,
parent sync, strict JSON, path/symlink guards and bounded fields are retained.
It proves only that the target-owned Run returned cleanly after that accepted
request. It does not prove inventory, Authority End/quarantine, serving,
cross-directory atomicity, cross-host behavior or power-loss durability.

`HashiCorpTargetStopSupervisor` can recover from a valid stopped marker without
redialing the target: it rereads and binds the accepted marker digest, then
performs the caller-owned inventory and completion publication. An accepted
marker without a stopped marker, a malformed/forked marker or a digest/binding
mismatch fails closed and never redials a possibly stopped target.
