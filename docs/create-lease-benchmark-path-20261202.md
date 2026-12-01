# Create-with-lease benchmark path correction

The 1000-operation, c=1 smoke workload previously called only
`Client.CreateData`. That method intentionally remains scalar, so the benchmark
did not exercise the optional `create_data_with_lease` path even when the
candidate server advertised `CreateWithLease`. A wall-clock comparison from
that client would therefore be a no-op with respect to the create/lease range.

Only the measured new-file `write` action now calls
`Client.CreateDataWithLease`. A first real smoke run also routed `seed_data`
through the new API; 16 of 32 concurrent seed workers received EAGAIN from the
bounded writer-lease plan capacity. That failure is retained as an invalid run.
Seeding, chunk writes and sync setup retain their historical scalar create so
their workload is not changed or conflated with the measured write path.

A baseline server that does not advertise the immutable capability falls back
to the original scalar create before proposing anything. A candidate server
advertises the capability and receives the combined namespace-create plus
writerlease-acquire request. Each raw worker result records
`create_data_path`; the measured write records `create_data_with_lease` on the
candidate, while baseline and setup actions record `scalar_create_data`.

`Client.HasCreateWithLease` reads the session capability under the same
connection lock used by reconnect. Reconnect still rejects a capability
withdrawal, so the result cannot describe a silently downgraded session.

This is a harness and observability correction, not a performance result. It
does not change the production default, RF3, Sync, quorum, CAS, Lease/Fencing,
or the Authority command count. A new three-pair c=1 A/B must be bound to
exact binaries and must retain the predeclared 5% median, two-of-three positive,
zero-failure, and RF3/cleanup gates. The historical 20.54x old/current gap,
cross-host operation, and physical power loss remain OPEN.

A later c=2 smoke also exposed cleanup-permit backpressure inside the optional
create path. That path now falls back before proposal instead of surfacing
`EAGAIN`; see
[cleanup-pressure fallback](create-lease-cleanup-fallback-20261202.md).
