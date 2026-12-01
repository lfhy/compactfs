# Create-with-lease cleanup-pressure fallback

## Failure

The first valid-scope smoke run at candidate `14c490ed` passed the c=1 write
stage but failed c=2 after 502 completed operations. One writer received
`EAGAIN` while creating its next file. The failure was reproduced by the real
three-Meta, RF3 Data, Gateway and Auth processes; no report was treated as a
performance PASS.

`handleCreateDataWithLease` reserves one `cleanupSlots` permit before it builds
the durable create and writerlease range. When asynchronous lease cleanup has
temporarily consumed all 64 permits, the optional optimization returned
`EAGAIN`. No namespace image, Authority proposal, inode or lease had crossed a
durable boundary at that point, so treating it as a failed user file was wrong.
The cleanup backlog is internal backpressure, not a create conflict.

## Fix

The handler now returns the explicit `createLeaseFallback` response while
holding no proposed work. The client then executes the original scalar
`create_data` and later first-write Acquire path. The existing deferred cleanup
aborts the prepared create reservation and releases the pending handle and
mutation counts. No unknown ACK, replay or partial lease is introduced.

`TestCreateDataWithLeaseCleanupPressureFallsBackBeforeProposal` fills the
single cleanup permit, verifies exactly one create-with-lease request followed
by exactly one scalar create, checks the durable namespace entry, and proves no
writerlease remains. The existing create-with-lease negative controls continue
to cover name conflict, indeterminate results, panic, late Apply, handle
installation failure, expiry and capability fallback.

This removes a user-visible transient failure. It does not establish a
throughput gain. The next A/B still needs the predeclared three pairs and must
report when cleanup pressure causes the measured file to use scalar fallback.
