# HashiCorp pre-start source-capture binding

The offline HashiCorp pre-start executor accepts an optional authenticated
weighted source-capture artifact. When supplied, `prepare` publishes a v2
pre-start plan containing its normalized path and SHA-256. Every later
`inspect`, checkpoint and rollback observation reloads the capture and checks
its source manifest, durable fence, native migration ID, image bytes/digest and
conversion-receipt identity. A missing, replaced or noncanonical capture fails
closed before any quarantine rename.

The empty option retains the v1 plan format and behavior for existing packages.
The server entry point is `compactfs server migration-authority-first-start
... --source-capture PATH`.

This closes an offline evidence association gap only. It does not create roots,
convert weighted WAL/native state, start Raft, install a fence, grant serving,
provide cross-directory atomicity, or qualify cross-host/power-loss behavior.

Normal/race Authority pre-start tests cover v2 creation, capture replacement
and missing-capture rejection; server command parsing covers the optional flag.
