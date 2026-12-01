# Whole-file benchmark path and timing

`benchmark-multiwriter-client.go` now sends each measured `write` file through
`Client.CreateDataWriteClose`. The complete call is inside the existing single
`opBytes` wrapper, so create lease, prepare, RF3 upload, final publication,
fresh Sync and Close all contribute to one latency sample and one operation.
Successful files add their payload bytes once to `timed_bytes`; sampled
readback and checksum work remain outside the timed closure.

Every measured write worker emits a bounded `whole_file_close` object:

```json
{
  "api_available": true,
  "attempts": 1000,
  "paths": {
    "combined": 1000,
    "ordinary_fallback": 0,
    "create_lease_fallback": 0,
    "scalar_no_api": 0,
    "unknown": 0
  },
  "outcomes": {
    "durable_closed": 1000,
    "mapping_committed_close_pending": 0,
    "rejected": 0,
    "unknown": 0
  }
}
```

`Path` comes from `WholeFileCloseResult.Path`, after the client selected a
branch. Capability negotiation is not treated as actual path evidence. A
baseline product server that does not advertise the combined capability is
expected to return `ordinary_fallback`; that run still measures the current SDK
client against the older server binary. It is not a claim that the old source
tree compiled this client.

The Python producer rejects mixed API availability across workers, attempts
that do not equal the requested partition, path or outcome totals that do not
match attempts, any unknown path/outcome, and any non-`durable_closed`
outcome. It records the validated aggregate on the stage. The independent
evidence verifier checks the same bounded shape and exact raw aggregate when
the field is present. Historical evidence without this field remains explicitly
degraded rather than inferred.

The verifier also requires measured `write` `timed_bytes == bytes`, so setup or
readback bytes cannot disappear from the timed-write accounting. It does not
require `combined`: `ordinary_fallback` is valid mechanism evidence and is not
an optimization hit.

Static regression:

```bash
CGO_ENABLED=0 GOWORK=off go test \
  scripts/benchmark-multiwriter-client.go scripts/benchmark-multiwriter-client_test.go
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/benchmark-multiwriter_test.py
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-multiwriter-evidence_test.py
PYTHONDONTWRITEBYTECODE=1 PYTHONINTMAXSTRDIGITS=0 python3 -B \
  scripts/verify-multiwriter-evidence_test.py
```

These tests validate harness selection and evidence plumbing only. A performance
qualification still requires exact candidate and baseline binaries, a
predeclared matrix, real product processes, zero failures, RF3/cleanup checks
and an independently bound result. Same-host loopback remains a diagnostic,
not cross-host or power-loss evidence.

