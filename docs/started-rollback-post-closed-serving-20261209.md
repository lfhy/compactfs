# Started-rollback post-`closed` full-Meta serving

2026-12-09, PASS scoped on one host. This record extends the real
three-process started-rollback lifecycle from `closed` to actual serving; it
is not cross-host, power-loss or formal performance evidence.

## What runs

`TestMetaInitializationTransitionProductRolloutProcesses` uses the product ELF
and retains the existing chain:

- real three Meta + three RF3 Data processes;
- operator snapshot before rollback;
- target-stop RPC, three stopped markers, target proof;
- whole-root control copies and three control-only processes;
- control-bound quarantine and `started-rollback-end` to checkpoint `closed`.

After `closed`, the test now:

1. terminates the three control-only processes and waits for both ports;
2. starts each **verified control root** as a full `MetaServer.Run` on the
   same member identity and Raft address, with target-stop disabled;
3. waits for one held, non-active leader and an identical applied cut on all
   three members;
4. starts the same three RF3 Data roots;
5. runs the real CLI `server migration-fence clear --migration-id ...`;
6. waits for Meta health/active serving and Data `/healthz`;
7. verifies the ended operation and fence are absent;
8. reads the pre-cut files `authorized-first-start.bin` and
   `source-native-marker`, then writes and reads `post-closed-rollback.bin`
   through the real `cluster/files` client.

The original stopped roots remain quarantined and byte-identical; the test
serves from the verified control copies created before quarantine. This is the
intended started-rollback working-root path, not a rewrite of the quarantine
record.

## Result

Run at binary SHA-256
`c8a8eefdf87151b12f74d8f30344603d6d7c5554bf1163d826905e8a21c3bb3f`,
root `/srv/compactfs-xfs/disk4/startrb-postclosed3-xLr8uN`:

- `PASS` in 12.53s;
- restarted full cluster leader `meta-2`, term 6, applied cut 39;
- exact fence clear succeeded;
- both pre-cut reads matched their original payloads;
- the new 16 KiB file wrote and read back;
- ended operation token was absent.

The first two attempts exposed two real startup bugs that are now fixed
separately: accepting an application-equivalent newer operator snapshot on a
full runtime, and replaying the exact End hold-release fence reinstall. No
snapshot envelope, Raft configuration, volume format or wire format changed.

## Open

Same-host loopback only. Cross-host, physical power loss, 24h retention,
dynamic membership and formal performance remain OPEN.
