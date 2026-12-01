# Combined begin/prepare fresh-gate reuse (2026-12-02)

## Scope

The optional fixed/raw `direct.begin_prepare` path no longer performs a second standalone service-generation Gate between its begin and prepare phases when a generation-bound batch issuer is configured. The dispatcher still performs the request entry Gate. The new `ServerConfig.IssueBatchAtGeneration` capability signs independently approved grants only after checking the Files runtime's captured term/activation inside the same fresh Authority view. A generic `IssueBatch` does not provide that proof and retains the historical middle Gate.

Before a non-canonical write can receive credentials, the generation-bound issuer must complete that combined view. A canonical hit returns no credentials, so the handler performs an explicit fresh Gate after preparation. Canonical publication remains a separate `direct.publish_commit` or `direct.publish_commit_close` request with its own entry Gate and commit admission.

`NewServer` rejects `IssueBatchAtGeneration` without a `Gate`. A nil generation-bound issuer retains the previous admission path.

## Why this is safe

- The removed Gate performed no durable mutation. Between it and prepare, `directBegin` installs only request-owned local lease/plan state and completes the ordinary snapshot and placement preparation.
- For a non-canonical object, `grants` cannot return credentials until the generation-bound issuer has checked the exact captured term/activation and signed inside one fresh Authority view. Failure returns no plan, and the existing deferred cleanup releases the exact installed lease and placement reservation.
- A canonical object issues no Data credentials and takes an explicit fresh Gate after preparation. It still cannot change the namespace; the client must issue the separately gated final publication request.
- A plain `cluster.BatchIssuer` or scalar issuer retains the old middle Gate, so the weaker signing contract cannot silently gain the stronger admission behavior.
- Lease/Fencing, CAS, expiry, RF3 receipt verification, the placement plus namespace ordered range, both native Apply/Sync edges, the post-publication `SyncMetadata`, and every Raft quorum boundary remain unchanged.
- Unknown ACKs, definite errors, malformed responses and explicit busy results retain the existing no-replay/fallback policy.

For an eligible non-canonical window this removes one serial fresh read-quorum wait from `direct.begin_prepare`: the request has the dispatcher entry Gate and the generation-bound signing view instead of those two plus a separate middle Gate. Canonical hits still take a fresh Gate after preparation. Plain and scalar issuers retain all previous Gates.

## Tests

- The combined issuer-failure test proves the request reaches the generation-bound issuer only after the durable begin lease is installed, issues exactly one entry Gate, returns `EAGAIN` without a Data request, preserves an empty namespace, and hands the exact acquired token to cleanup.
- The plain-issuer tests verify the second Gate is retained for both nil and generic `IssueBatch`; a rejected middle Gate still performs no replay or Data request and cleans the exact acquired token.
- The canonical-hit tests verify a generation-bound run does not sign. The success case executes the post-prepare Gate; the rejection case releases the exact lease and placement reservation under a one-entry budget, leaves the namespace unchanged and issues no Data request.
- A real Meta-generation test installs generation A, advances to term/activation B during the issuer's fresh-view callback, and proves signing is never called; the captured generation then succeeds without any scalar fallback.
- The Quiesce lifecycle test blocks the real generation-bound signer after begin, verifies Quiesce cannot capture while the admitted combined operation runs, allows the admitted operation to finish, and aborts the returned plan.
- Existing busy/fallback, lost ACK, cancellation, malformed reply, RF3 and upgrade tests remain active.

Focused normal and `-race` tests pass. The affected `fs/cluster/files` package, full `CGO_ENABLED=0 GOWORK=off go test ./... -count=1`, `go vet ./...`, and pure-Go `go build -trimpath` also pass. This record does not claim throughput from unit-call counts. A separately predeclared exact-ELF A/B is required before any performance adoption claim. The same-host result will still not qualify cross-host networking, physical power loss, SIGKILL/reopen or formal 10k/100k throughput.
