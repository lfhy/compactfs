# HashiCorp target-stop handler builder (2026-12-06)

`cmd/cluster.BuildHashiCorpTargetStopHandler` is the explicit assembly point
for the target-side stop route. A caller-supplied `TargetStopHandler` always
wins. If the caller supplies only `TargetStopAccepted`, the builder derives
`hashicorp-target-stop-intent.json` under the exact Authority member directory
and binds the callback to the configured member identity before constructing
the authenticated handler.

The callback is a bounded enqueue hook. It must return without cancelling,
waiting for, or inspecting the serving process; the external supervisor still
owns Stop/Wait, post-stop inventory, completion publication and Authority
release. A nil callback leaves the route unavailable, and relative or invalid
marker directories fail before `Run` assembles the RPC server. This step adds
no default lifecycle action, serving grant, wire change or volume-format
change.

Focused normal tests cover canonical directory validation and direct-handler
precedence. This is same-process assembly evidence only; product three-node
target-stop and cross-physical-host/power-loss qualification remain open.
