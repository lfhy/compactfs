# Meta HashiCorp product Stop→batch inventory (2026-12-06)

The Meta product netns gate now stages one canonical migration manifest and
one target manifest per member through `PrepareHashiCorpAuthorityRootSet`
before starting HashiCorp Meta. The target-stop fixture reads the staged target
and uses each explicit Authority root. After the existing quorum, stale-writer,
restart and authenticated target-stop checks, the gate builds three strict
target-stop supervisors and an explicit `<authority-root>/hashicorp` state map.
All target-owned stopped markers are required before one
`InspectHashiCorpTargetState` plus SHA-256 pass; three completion markers are
then checked to carry the same digest.

The real product run used three Meta and three RF3 Data product processes in
owned Linux netns/veth links under `/srv/compactfs-xfs/disk4`, with the pure-Go
`compactfs` ELF. Normal and race runs passed, including majority loss/recovery,
stale writer rejection, restart/catch-up, and batch inventory. This remains
same-host and empty-cut evidence only. It does not prove weighted WAL/native
conversion, owner drain, Authority operation hold/End, quarantine integration,
cross-directory atomicity, cross-host behavior, power loss, or formal
performance qualification.
