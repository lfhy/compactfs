# Auth HashiCorp product Stop→batch inventory (2026-12-06)

The opt-in Auth product netns gate now exercises the manifest-bound batch
adapter after the existing authenticated target-stop check. It loads the
staged target manifest, builds one strict supervisor per member, reuses the
first member's target-owned stopped marker, stops the remaining members over
the authenticated mTLS RPC path, and invokes
`NewHashiCorpTargetStopInventorySetWithStateDirectories` with explicit
`<authority-root>/hashicorp` state directories. `RunAllStoppedThenInventory`
then performs one `InspectHashiCorpTargetState` plus SHA-256 pass and publishes
three completion markers carrying the same aggregate digest.

The real product-ELF run used `/srv/compactfs-xfs/disk4`, three owned Linux
netns/veth links, the staged migration and target manifests from the preceding
empty-cut assembly, and `CGO_ENABLED=0 GOWORK=off`; normal and race runs passed.
The helper `AuthServer.Run` path still runs its separate target-stop gate and
does not claim product batch inventory.

This closes a same-host Auth product Stop→batch local inventory check. It does
not prove weighted WAL/native conversion, distributed owner drain or Authority
End/quarantine, cross-directory atomicity, cross-host behavior, physical power
loss, or formal performance qualification. The earlier target-only and
identity-mismatch failures remain retained as negative evidence; checks were
not weakened.
