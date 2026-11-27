# HashiCorp static voter configuration gate（2026-11-27）

`hashicorp-raft` uses the static member list as an all-voter Raft configuration. `fs/cluster.Config.Validate` now rejects a HashiCorp identity before any Authority marker or Raft directory is opened when the paired consensus members contain a zero/oversized weight, unequal positive weights, or a zero/oversized priority. The gate also requires the HashiCorp and HTTP consensus member IDs to be the same set, requires certificate pins to have no extra IDs, and requires the local `Advertise` address to be the address of the local static member.

The HashiCorp transport address remains independent from the consensus HTTP endpoint; the valid test intentionally uses `127.0.0.1:17410` for Raft and `https://127.0.0.1:7410` for HTTP. No address string equality is inferred across protocols. `Bind` may remain a listener address distinct from `Advertise`.

This is a configuration fail-closed repair, not a migration or performance result. Existing volumes and wire formats are unchanged. Configurations that relied on omitted or zero weighted fields for an explicit HashiCorp engine must be regenerated with equal positive voter weights and positive priorities before startup. The production default remains weighted and the offline WAL/native migration gap remains open.

Validation:

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster -run '^TestHashicorpConsensusValidation$' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/...
```
