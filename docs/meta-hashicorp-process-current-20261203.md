# HashiCorp Meta three-process gate at current HEAD (2026-12-03)

The current pure-Go product binary from `4c5f0987` passed
`TestMetaHashiCorpNetworkIsolationReal` with three separate Meta processes,
three RF3 Data processes, authenticated HashiCorp mTLS relays, and the real
gateway.  The test covers a live follower relay block and catch-up, loss of
the leader's majority with mutation rejection, leader termination, replacement
election, restart catch-up, and read/write readback after failover.

Normal test time was 5.044 s; the race harness (the spawned product remains
the same pure-Go ELF) passed in 7.029 s.  Raw logs are retained on disk4:

* normal SHA-256 `2873eaac3484703c2b400c6dfff7766b922ecdbfb3a7b2834de9330e89fd283e`;
* race SHA-256 `c99eb0ee7288c43a0f665bee4a89fd2280935a6b49445f843f0a4414263794a6`;
* product ELF SHA-256
  `93fc97c8fb24044225890a3b9817cd2c4e09b0a3377510f7ad2e6aadb26c65f7`.

This is same-host process/relay evidence.  It does not qualify a
cross-physical-host partition, power loss, operator drain/fence, weighted WAL
or native conversion, or a production default engine switch.  The separate
Linux netns/iptables gate remains the stronger same-host network isolation
record.
