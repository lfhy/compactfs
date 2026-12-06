# Target-stop Accepted response boundary (2026-12-06)

A product target-stop callback can cancel `Run` immediately after it enqueues
an accepted request. The product HTTP/WebSocket listener may then close before
the RPC writer has queued the `Accepted` response, producing a client EOF even
though the target accepted the durable intent.

The RPC server now places a response-queued channel in each handler context.
`RPCResponseQueued` closes after the response has entered the connection writer
queue. `RunWithHashiCorpTargetStopResponse` and the Meta/Auth CLI assembly pass
that context through the callback; the lifecycle watcher cancels Run only after
the channel closes. The old callback API remains unchanged for callers that do
not need this boundary.

The new RPC unit test and real Auth product-ELF normal/race netns gate exercise
the ordering. This fixes response delivery ordering without sleep, TTL or
process-local lock semantics. It does not provide completion inventory,
Authority End/quarantine, cross-host or physical-power-loss guarantees.
