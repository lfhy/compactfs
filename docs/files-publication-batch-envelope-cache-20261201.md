# FastCDC publication envelope cache (2026-12-01)

`uploadBatchLeaves` already carries the cumulative encoded size of each
`directPublication`. The remaining candidate-page check still marshaled the
same `{lease, session, handle}` JSON envelope for every leaf. The client now
caches that exact envelope length for one upload window and invalidates it if
the lease, handle, or session changes. The final `publicationBatchRequest`
marshal remains the sole wire encoder, so JSON escaping, request bounds, and
the `direct.publish_batch` protocol are unchanged.

This removes repeated local JSON encoding and allocation from the bounded page
preflight. It does not change RF3 PUTs, `Store.PublishBatch`, Lease/Fencing,
CAS, mapping `direct.commit`, Sync/quorum, cancellation, or unknown-outcome
handling. The focused normal and race tests passed on disk4; no new end-to-end
throughput workload was run, so this is a local hot-path optimization rather
than a formal performance qualification or a claim that the historical
old/current gap is closed.

Validation:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files \
  -run 'TestDirectPublishBatch(RequestSize|LeafPages|CDCWriteAndAppend|AppendSecondWindow)' -count=1  # PASS
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files \
  -run 'TestDirectPublishBatch(RequestSize|LeafPages|CDCWriteAndAppend|AppendSecondWindow)' -count=1  # PASS
```

`TestDirectPublishBatchRequestSizeCacheTracksSession` compares the cached
estimate with canonical JSON after a session change; existing escaped-field
and 63/64/65-page boundary tests remain in force.
