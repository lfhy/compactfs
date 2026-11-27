# Current weighted/HashiCorp netns gates at `b461404` (2026-11-28)

The real Linux veth/netns gates were rerun from clean source `b461404`. All
product binaries, Go caches, temporary directories and test roots were under
`/srv/compactfs-xfs/disk4/cpfs-netns-b461404-r1`; no `/data1` path was used.
After every run, the owned network namespaces and product processes were gone.

Product binaries:

- pure Go: `/srv/compactfs-xfs/disk4/cpfs-netns-b461404-r1/compactfs-normal`,
  SHA-256 `cdd334556bc62fee40525fac626beadad87357fb0462bb2f4a850ef01ad52fde`;
- race: `/srv/compactfs-xfs/disk4/cpfs-netns-b461404-r1/compactfs-race`,
  SHA-256 `a6feb2be0b978cfc56b710ba128b3b1c568ff717eb1af5846441ce08e1c04eb8`.

| Gate | Result |
| --- | --- |
| weighted Meta + RF3 Data, pure Go | PASS, 21.663s |
| weighted Meta + RF3 Data, race product and harness | PASS, 30.408s |
| HashiCorp Authority, pure Go | PASS, 1.462s |
| HashiCorp Authority, race | PASS, 2.355s |

The weighted gate exercises follower isolation, loss of a majority, old-leader
isolation/SIGKILL, replacement and restart catch-up. The HashiCorp gate
exercises three-node majority, minority rejection, replacement leadership and
old-node catch-up. These are real same-host namespaces and processes. They do
not prove cross-physical-host networking, power-loss recovery, shared-block
fencing, the default HashiCorp engine switch, native/WAL migration, or formal
performance qualification.
