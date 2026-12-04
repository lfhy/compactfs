# Migration authority seed action-scoped flags

2026-12-05 the `migration-authority-seed` CLI rejects flags that have no
meaning for the selected action. `prepare` rejects `--bundle`; `rollback`
rejects source manifest/fence/membership/capture, receipt, image, and bundle
inputs; `sidecar` rejects source fence/membership/capture, image, and
quarantine inputs. This prevents a TOML or CLI value from being silently
ignored and mistaken for an evidence binding.

The action checks only input assembly. It changes no on-disk format, wire
protocol, seed executor, rollback semantics, or serving gate. Normal CLI
tests cover every rejected flag group; the full server and repository gates
remain required before commit.
