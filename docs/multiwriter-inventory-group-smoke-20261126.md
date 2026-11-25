# Multi-Writer smoke after Data inventory group commit (2026-11-26)

The clean `6b5fe12` binary ran the real multi-process smoke profile with one
Gateway, one Auth, three Meta voters, and three RF3 Local Data processes. The
runner used only `/srv/compactfs-xfs/disk4`, dynamic loopback endpoints, and its
owned process/state directories; `/data1` was not accessed.

Command:

```bash
CGO_ENABLED=0 GOWORK=off python3 -B scripts/benchmark-multiwriter.py \
  --profile smoke --work-root /srv/compactfs-xfs/disk4 \
  --min-free-gib 100 --max-total-hours 1 --stage-timeout 600 \
  --network-interface lo \
  --report /srv/compactfs-xfs/disk4/cpfs-inventory-group-smoke-20261126.json \
  --summary-report /srv/compactfs-xfs/disk4/cpfs-inventory-group-smoke-20261126-summary.json \
  --binary /root/compactfs/bin/compactfs
```

The report and summary both record `success=true`, 33 stages, zero failures,
and `still_running_owned=[]` after cleanup. Report SHA-256 is
`b4e64767e72ec9d40f9b8fb6915b37a0110a5a66184eface278eb214317d2d7b`;
summary SHA-256 is
`64441dfed25031886df4163dd50b4ab90e1f0cbfe23174d0fb30264bdd17f08d`.
The binary SHA-256 is
`7d9b40509a674d07b2f62f34dc9935fdbe9170b4c8a707194f9d27cee856edf4`.

Representative stages were seed-smoke-data 12.991 s, write-c1 15.785 s,
write-c2 13.432 s, append-c1 14.984 s, append-c2 14.033 s, and
randomwrite-c2 11.981 s. These values are one same-host loopback diagnostic
sample. The run validates correctness, cleanup, and no obvious regression after
the catalog change; it does not isolate the inventory queue's effect from
payload fsync, RF3 receipt, Meta quorum, host load, or network latency. It is
not a formal throughput comparison, cross-physical-host result, power-loss
result, or production qualification.
