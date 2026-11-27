# direct.begin retry timer reuse

`fs/cluster/files` retries `direct.begin` only after an explicit `EAGAIN` response. The retry is a confirmed-busy wait; transport errors and ambiguous mutation outcomes still return without replaying the request.

The client now owns one retry timer for the whole bounded loop instead of allocating a new `time.Timer` for every 2 ms delay. The existing two-minute retry deadline, caller cancellation, and request ordering are unchanged. The timer is reset only after the previous tick has been consumed, and deferred cleanup drains a concurrently fired tick.

This is a client-side allocation reduction for high-contention busy loops. It does not change lease admission, pending-plan budgets, Authority quorum, Data RF3, Sync, or the mutation confirmation boundary. It is not an end-to-end throughput qualification.
