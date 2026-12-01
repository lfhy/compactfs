# Authority replicated migration fence control

`MigrationFence` used to be written only to each process's local
`authority.db`. A leader could therefore acknowledge a fence, stop, and leave
the replacement leader without that write barrier. The replacement could then
activate and accept a write.

The Authority now sends a strict `compactfs-authority-migration-fence-command`
v1 through the active weighted or HashiCorp Raft log for both install and
clear. The command is separate from the application `Entry` journal, so
`Last`, `Committed`, `Applied`, `HeadHash`, and the migration source cut do not
move. Each member applies the command by one bbolt transaction that updates
the migration-fence bucket, a control marker, and the persisted Authority
state. The proposing leader pre-retires its current activation term before
enqueueing the control record because activation callbacks do not take the
Authority gate; the committed apply then makes that suspension durable on
every member. A definite pre-proposal failure releases this temporary gate;
an indeterminate proposal remains retired and requires an explicit retry.
Different fence identities fail closed; equal installs and clears are
idempotent. The marker records engine identity, control operation, Raft
index/term, payload digest, and (for install) the fence digest. A healthy
same-fence retry first proves a fresh quorum/cut and then reuses this marker,
avoiding another control log entry.

While a fence is active, Authority snapshot capture returns `ErrMigrationFenced`.
This keeps the control command in the retained consensus log; the current
CPFSAIM1/CPFSAUS1 images do not yet carry fence state. A later snapshot-format
step must add explicit fence metadata and compatibility tests before this gate
can be removed.

The command is a wire-format addition. A mixed cluster with an old voter
rejects the command and returns an indeterminate result; it never falls back to
a local fence. Operators must upgrade every voting member before installing a
replicated fence. Automatic capability negotiation, the snapshot v2 migration,
and a cross-physical-host rehearsal remain open.

Authority startup now applies the same strict canonical decoder to the durable
fence bucket, so duplicate fields and trailing bytes cannot be loaded as a
runtime fence.

The authority package tests cover canonical/duplicate-key rejection, atomic
marker publication, no-extra-log same-fence retries, existing HashiCorp
fence/restart behavior, and the opt-in Linux netns/veth majority/read gates.
The netns evidence is same-host only and does not qualify physical power loss.
