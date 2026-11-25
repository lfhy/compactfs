# HashiCorp target-state transfer CLI

`cpfs server migration-target-state transfer` and `rollback` expose the
offline Authority target-state wrapper for an operator. Both actions require a
canonical target manifest and a canonical NodeID-to-state-directory JSON map;
`transfer` additionally requires the canonical source inventory/map and
publishes a destination inventory, while `rollback` requires that inventory
and a quarantine directory.

Example:

```bash
cpfs server migration-target-state transfer \
  --target-manifest /path/hashicorp-target.json \
  --source-inventory /path/source-inventory.json \
  --source-state-dirs /path/source-dirs.json \
  --destination-state-dirs /path/destination-dirs.json \
  --destination-inventory /path/destination-inventory.json

cpfs server migration-target-state rollback \
  --target-manifest /path/hashicorp-target.json \
  --destination-state-dirs /path/destination-dirs.json \
  --destination-inventory /path/destination-inventory.json \
  --quarantine /path/quarantine
```

The same fields are available under `[cluster.migration_target_state]` in the
TOML configuration. The command validates bounded regular files and exact
canonical JSON maps, then calls the Authority transfer API and prints a small
JSON result. It does not stop or start services, fence writers, copy native
domains, import or convert WAL/snapshots, or make a cross-directory atomicity
claim. A partial transfer leaves per-member progress for retry; rollback
quarantines members without deleting them and retains the inventory as
evidence.
