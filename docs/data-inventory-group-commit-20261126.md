# Data inventory group commit (2026-11-26)

The Data maintenance catalog now uses a bounded, process-local update queue when
`MaintenancePath` is enabled. Concurrent descriptor-intent updates are collected
for at most 1 ms or 256 requests and applied in one bbolt transaction. Every
caller waits for that transaction to finish before the PUT path can publish its
receipt, so the inventory-before-payload and receipt durability boundaries do
not move. Payload file fsync, object-directory sync, RF3 receipts, Meta quorum,
and fencing are unchanged.

The queue is drained before `Server.Close` closes the catalog. A transaction
failure is returned to every request in that batch; a later request can retry
through the normal catalog path. The queue is only a local syscall optimization
inside one Data process. Separate processes and physical nodes do not share it,
and it is not a distributed commit or durability guarantee.

On the same disk4 temporary catalog workload (8 iterations of 32 concurrent
`recordInventory` updates, `CGO_ENABLED=0 GOWORK=off`, source parent `ccdb992`),
the parent performed 32 catalog write commits per operation at 2.496699 ms/op.
The working tree implementation performed one catalog commit per operation at
2.096512 ms/op. This is a bounded catalog microbenchmark, not an end-to-end
Data/RF3 throughput qualification; the temporary test and database were removed
after the run.
