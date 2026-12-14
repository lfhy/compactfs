# Async raw-first compactor

`fs/cluster/files/async_compactor.go` adds an independently stoppable
bounded worker for remote raw-first writes. It accepts only scheduling hints;
the startup and periodic scans reread the namespace and recover hints dropped
because the local queue is full or the process was restarted.

Each attempt first verifies that the namespace still points at the exact raw
reference, reads and verifies the placement representation, encodes outside
the foreground request, then calls `Store.ReplaceRepresentation`. That
operation retains RF3 receipt/Authority/native-Sync semantics. Only after the
replacement is canonical does the worker call namespace `ReplaceChunk` with
the expected raw reference. A concurrent writer therefore wins the metadata
CAS without being overwritten, and an old Data object remains readable.

The queue and worker are local scheduling machinery, not a distributed lock or
durability proof. This step is not wired into `Server` or the client capability
yet, so production direct writes remain synchronous. Tests use in-memory
namespace/placement stubs and verify retries, startup scan and stale task
handling; they are not cross-host, power-loss or formal performance evidence.
