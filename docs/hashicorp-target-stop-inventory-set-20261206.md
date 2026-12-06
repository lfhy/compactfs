# HashiCorp target stop and inventory set

`HashiCorpTargetStopInventorySet` is a caller-owned assembly adapter for the
started-rollback target boundary. Its constructor validates one strict
`HashiCorpTargetStopSupervisor` per member in the immutable target manifest and
requires `RequireInventory=true`. `Run` follows manifest order, re-reads each
canonical stop intent, invokes that member supervisor, and verifies the
returned completion's member, intent path/digest, caller identity, accepted
marker and post-stop inventory digest before returning proof-adapter records.

A persisted completion remains the supervisor's retry boundary, so a retry can
succeed without the target process or RPC endpoint. The adapter does not create
RPC clients, stop processes, collect inventory itself, grant serving, release
Authority holds, or alter the legacy CLI. Tests use isolated disk4 state only;
this is same-host assembly evidence and does not qualify cross-host, power-loss
or cross-directory atomicity.
