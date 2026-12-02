# HashiCorp native replay read batching (2026-12-03)

`0ee4c2b0` changes HashiCorp startup reconciliation so it reads a bounded
contiguous journal window in one bbolt read transaction, closes that read
transaction, and then applies the entries through the existing per-entry
write/native path. Each window is limited to 128 entries or 4 MiB; one larger
entry is accepted by itself so recovery can still make progress. Sequence,
JSON decision, domain registration, native watermark, and existing
`applyEntryTx` checks remain in force. The Authority journal, volume format,
wire protocol, quorum, Sync, and confirmation boundaries are unchanged.

The test suite covers windows crossing 128 entries, a missing sequence, and
corrupt JSON. Main-tree evidence on the isolated disk4 logs is:

* `go test ./fs/cluster/authority -count=1`: PASS, 80.296 s;
* targeted `go test -race` replay/HashiCorp tests: PASS, 7.025 s;
* `go test ./... -count=1`: PASS, 107.723 s;
* `go vet ./...` and pure-Go trimpath build: PASS.

Log SHA-256 values are `7f7eaa10b8ef3836119bf3f138ba2a8f9d7d1438d0a3185566626c192207f294`
(Authority normal), `18ed9931f349caa95ddf143d34981f01c978209c32e62873755ea58f39c72482`
(targeted race), and
`3f81872931095ed242dfd78fd3a90377d7653c3efd93ef0a63d736e258d7eea7`
(full repository). The resulting ELF SHA-256 is
`16cde41d3b37e053ee8e96c5e439022a28d798663942553a8766ab975548c27a`.

This is a bounded recovery-I/O optimization and correctness regression gate;
there is no before/after throughput or formal performance qualification.
