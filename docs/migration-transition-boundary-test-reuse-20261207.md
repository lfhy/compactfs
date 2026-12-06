# Migration transition boundary test fixture reuse

The `TestMigrationInitializationTransitionConfigRefusalsBeforeState` matrix
now builds its real weighted Authority/source fixture once and deep-copies the
configuration maps for each refusal case. The cases still use distinct source
image paths and assert that validation writes no rollout state, runs no
lifecycle command, and promotes no first-start artifact.

On the same working tree, a single focused run changed from about 13.3 seconds
with one Authority startup per case to about 0.45 seconds with one shared
read-only fixture:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run TestMigrationInitializationTransitionConfigRefusalsBeforeState -count=1
before: 13.347s package time
after:   0.449s package time
```

These are local test wall-clock observations, not a product throughput or
durability qualification. The real product/netns tests and the full repository
gates remain required.
