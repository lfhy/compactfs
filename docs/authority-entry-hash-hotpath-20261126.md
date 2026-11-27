# Authority apply entry-hash hot path

Weighted and HashiCorp Authority apply callbacks already validate the decoded
command hash before entering their serialized journal write. The journal write
helpers now have private validated variants, so those callbacks do not marshal
the same payload a second time only to repeat that hash check. The ordinary
`storeEntry`, `storeCommittedEntryWithStatus`, and `applyRaftEntryTx` wrappers
remain checked for direct recovery, replication, administrative, and test
callers. No command bytes, hash input, bbolt transaction, native Apply,
quorum, commit/abort, or confirmation boundary changes.

The controlled benchmark compared the checked and validated committed-store
sub-benchmarks on the same Intel Xeon Gold 6336Y host, with separate temporary
roots below `/srv/compactfs-xfs/disk4`, `CGO_ENABLED=0`, `GOWORK=off`, and
three one-second samples per sub-benchmark. The table reports the observed
sample ranges rather than a formal performance claim:

| payload | checked ns/op range | validated ns/op range | checked median B/op | validated median B/op | checked median allocs/op | validated median allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 B | 80,570–81,921 | 80,339–80,452 | 25,633 | 25,187 | 89 | 86 |
| 1 MiB | 8,853,000–9,060,000 | 7,598,000–7,742,000 | 12,100,303 | 10,678,010 | 113 | 109 |

The benchmark command was:

```bash
TMPDIR=$ROOT/tmp GOTMPDIR=$ROOT/go-tmp GOCACHE=$ROOT/gocache \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^$' \
  -bench '^BenchmarkCommittedStoreHashValidation/(checked|validated)_(128B|1048576B)$' \
  -benchmem -benchtime=1s -count=3
```

The benchmark fixture explicitly sets the accepted `MaxEntryBytes` to 64 MiB so
the 64 MiB sub-benchmark exercises the configured upper bound instead of
failing against the production default 8 MiB limit. These are local
bbolt/write-path measurements only; they are not Raft,
RF3, cross-host, crash, or production throughput qualification.
