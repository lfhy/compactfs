# Weighted source fence ID binding for legacy HashiCorp rollout（2026-12-04）

Legacy weighted→HashiCorp rollouts without a conversion receipt now reuse the authenticated membership sidecar's preinstalled `SourceFenceID` when creating durable rollout state. The source membership and durable fence already bind that ID to the Authority/native cut; generating a new random rollout ID made the later durable-fence reread reject every valid rollout before `Start`.

Receipt-backed rollouts retain the receipt-bound fence ID, and paired sources retain the historical random rollout ID contract. A real weighted fixture now asserts the prepared state uses the sidecar fence ID; the existing durable-fence clear regression remains negative.

This fixes rollout identity wiring only. It does not qualify operator drain, started fenced rollback, cross-host or power-loss behavior, or formal performance.
