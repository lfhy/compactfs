# Rollback before HashiCorp target transfer

`MigrationRollout.Rollback` now treats a missing HashiCorp destination
inventory as an empty target only when every configured destination member
directory is also absent. This covers a stop/fence failure before the
`starting` phase has transferred any state, so rollback can still quarantine
the Authority and native destinations and close its durable intent.

If any target member directory exists while the destination inventory is
missing, the rollout still calls the normal inventory-bound rollback and fails
closed. A partial publication cannot be silently treated as an empty target.
This change does not add cross-directory atomicity or lifecycle evidence.
