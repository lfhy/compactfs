# Files create batch decode allocation reduction

`parseCreateBatchReplyChecked` and `validateCreateBatchItems` now scan the
already bounded batch prefix for duplicate handles, inodes, leases, and names.
The public request remains limited to eight items; the parser retains its
existing behavior for direct tests with a larger slice. This removes four
short lived maps from each batch validation without changing the wire schema,
error precedence, Lease/Fencing, Authority ranges, RF3, native Sync, or
confirmation boundaries.

The focused benchmark is `BenchmarkParseCreateBatchReplyCheckedK8` and
`BenchmarkValidateCreateBatchItemsK8`. A 100-iteration diagnostic on the
current clean tree reported 10,112 B/65 allocs for the full parser (including
the returned `File` objects) and 0 B/0 allocs for item validation. These are
local allocation observations, not an end-to-end throughput qualification.
