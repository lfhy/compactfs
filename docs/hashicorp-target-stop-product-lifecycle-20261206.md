# HashiCorp target-stop product lifecycle bridge (2026-12-06)

`cmd/cluster.RunWithHashiCorpTargetStop` now supplies the product process
boundary for the accepted target-stop callback. The authenticated handler only
places the validated request into a capacity-one channel. A separate watcher
cancels the child `Run` context, and the command caller waits for `Run` to
return and complete its normal cleanup. A full queue or an already-canceled
process rejects new requests.

Weighted/HashiCorp Meta and HashiCorp/weighted Auth command assembly use this
bridge. It does not wait or cancel from the RPC callback itself, does not end
an Authority operation hold, quarantine roots, collect post-stop inventory or
authorize serving. Those distributed lifecycle steps and cross-host/power-loss
qualification remain open.
