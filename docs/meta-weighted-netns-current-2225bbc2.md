# Weighted Meta veth isolation gate at 2225bbc2 (2026-12-02)

The current pure-Go product binary (`2225bbc2`, SHA-256
`ed2f31cc80a37eed54a15c7cda24a96c2e9a626b1daee8942064049941dfe3eb`) passed
`TestMetaWeightedNetworkIsolationNetNS` with three Meta and three RF3 Data
product processes in owned Linux network namespaces and veth links.

Normal exited zero in 10.889 seconds; the race-instrumented harness exited
zero in 12.520 seconds. The normal command used `CGO_ENABLED=0`; the race
command used `CGO_ENABLED=1 GOWORK=off` for the test harness and the supplied
product ELF remained the clean pure-Go build. Raw logs are isolated on disk4:

- `/srv/compactfs-xfs/disk4/meta-weighted-netns-current-normal.log`, SHA-256 `5950c52dc8f202181f078957f083c3236a70058329bcacdfdaab1b02c24c874c`
- `/srv/compactfs-xfs/disk4/meta-weighted-netns-current-race.log`, SHA-256 `4fcbbc9fb98cbe4b741aa096b78de643e9d399aa10acd867c8367f5bb68f1a81`

The gate isolates one follower while a majority commits and catches it up,
then isolates both followers and verifies minority mutation refusal, restores
connectivity, kills the old leader, elects a replacement, writes through the
replacement and reopens the old member. This is real same-host veth evidence,
not an in-process relay. The missing window—keeping the old leader alive while
isolated, committing through the replacement, restoring its network and
rejecting a stale write to the still-running old endpoint—is a separate next
change; this report does not claim it.

The result does not qualify cross-physical-host networking, physical power
loss, external operator drain/fence, or weighted-to-HashiCorp WAL/native
conversion. It uses only isolated disk4 resources and no `/data1` data or
user services.
