# Authority view admission hot path

`weightedView` and `hashicorpView` perform an engine read barrier before a
view callback. The two pre-callback admission checks only need the scalar
journal state and live role/term proof, so they now use `transactStatus` and
the engine decorator instead of cloning the `DomainApplied` map with a full
`Status` snapshot. The final snapshot passed to the callback remains a full
`Status`, including all domain watermarks, and all read barriers, fencing,
apply serialization, and leadership checks remain in place.

This removes local map allocation and lock/read work from view admission. It
does not batch proposals, remove quorum confirmation, or establish an
end-to-end throughput qualification; the workload bottleneck remains the
per-operation Authority/Raft/RF3/native durable confirmation path.
