# HashiCorp conversion cold-restart correction

The first cut readback is required only while a target member is still in the
durable first-start state: `bootstrap-state.json` is `initializing` and the
first-start restore sidecar is present. In that phase the opened Authority
status must match the conversion receipt's journal count, head hash, and native
domain watermarks before activation can be released.

After the completed bootstrap marker is published, a target member may have
legitimate later entries. `hashicorpSnapshotPeersIfPresent` therefore validates
the receipt and completed inventory as static evidence and does not compare the
current journal cut with the historical receipt. This allows a member to cold
reopen and catch up after a post-cut write or leader change. The first-start
activation loop still performs the live readback before its first successful
activation, and no receipt, target, or inventory drift is accepted.

`TestPrepareHashiCorpAuthoritySeedStartsThreeMembers` now performs a real
three-process seed/readback run, appends after evidence promotion, restarts a
member at the advanced cut, and then exercises leader failover. It remains
same-host loopback evidence and does not prove weighted WAL conversion,
operator drain/fencing, cross-host behavior, or physical power-loss recovery.

Validation used for this change:

```text
GOWORK=off CGO_ENABLED=0 TMPDIR=/srv/compactfs-xfs/disk4/first-start-cut-fix-20261201 \
  go test ./fs/cluster/authority -run '^TestPrepareHashiCorpAuthoritySeedStartsThreeMembers$' -count=1
```
