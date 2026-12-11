# Authority product-capture fixture election stability (2026-12-11)

## Scope

`TestProductInitializationCaptureStrictProtocolAndBounds` failed once during a
parallel `go test ./...` run with:

```text
unavailable: metadata authority requires recovery and activation: product initialization owner generation differs
```

The retry loop in the test intentionally retries only an RPC that never entered
the product observer. That guard is correct: replaying an observer call could
duplicate already-published evidence. The remaining source of churn was the
three-voter fixture's 100 ms election timeout while the test verifies one
owner/generation across a real quorum barrier and two observer calls.

## Change

`productCaptureFixture` now sets a 3 s HashiCorp election timeout for this
single-owner protocol fixture. Leader replacement continues to have dedicated
fixtures; this test no longer treats ordinary test-host scheduling delay as an
unexpected leader change.

No production code, Raft/FSM behavior, product observer contract, wire bytes,
volume format, Sync/RF3, Lease/Fencing/CAS or durability boundary changed.

## Verification

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run '^TestProductInitializationCapture' -count=3
```

Result: PASS, 4.807 s. The failing test passed 3/3. This is test-fixture
stability only and is not distributed, crash, power-loss or performance
qualification.
