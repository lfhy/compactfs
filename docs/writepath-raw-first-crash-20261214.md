# Raw-first compactor crash/restart evidence

\`TestRawFirstCompactorCrashReopensAndScans\` starts a child Files fixture with
three RF3 Local Data members and a raw-first worker. The child completes the
foreground raw placement and namespace mapping, then holds the independent
worker before encoding, fsyncs a witness, and is killed with \`SIGKILL\`.

The parent reopens the same placement, metadata and Data roots with a fresh
worker and no in-memory hint. Its startup namespace scan discovers the durable
raw reference, encodes gzip, performs placement representation CAS followed by
namespace expected-reference CAS, and reads the content back by raw hash.
The test is also run under Go race instrumentation.

This is same-host process-crash/replacement evidence on Local RF3 fixtures. It
does not qualify physical power loss, torn writes, cross-host recovery or
formal throughput. The optional \`CPFS_RAW_FIRST_TEST_ROOT\` lets an operator
place the isolated temporary root under \`/srv/compactfs-xfs/disk2\`; the test
never uses \`/data1\`.
