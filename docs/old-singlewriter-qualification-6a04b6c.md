# Old single-writer comparison bound to `6a04b6c`

The detached current source at commit
`6a04b6c386c123d7c2dd23f66f703179db23033a` (tree
`fef374930c6e773f815e5be5c50d081cb740f150`) completed the declared three
rounds at scales 1,000 and 10,000 against the clean legacy ancestor
`f761ef6e81df0251e7d88975bea052b35d62916c`. Every current and legacy stage
reported success with zero failures; the independent verifier also returned
`status=pass`, `success=true`.

The raw report took 2,194.185 seconds (36m34s). Its SHA-256 is
`c8f928c78d8d8f632ac773bec7efd975a671bc21df4d836bee761de32e6bfdd5`; the
independent verification JSON SHA-256 is
`9997a7998a02aef0ca6bbe07056ebf1e2a2ea0505322d1b9c9db599faf265177`. Both
remain in the disk4-only evidence root:
`/srv/compactfs-xfs/disk4/cpfs-oldcmp-formal-6a04b6c/`.

At 10,000 objects, median throughput was 111.280 ops/s for current `write`
versus 2,287.875 for legacy, and 95.106 versus 1,852.775 for `append`.
Current `sync` was 758.344 ops/s versus 364,933.257 for legacy. These numbers
measure the declared confirmation boundaries: current three Meta + three RF3
Data processes and SDK RPCs, with RF3 receipts, metadata commit and explicit
`Sync(true)`; legacy is one local Native Afero process. They quantify the
same-host durable distributed cost and are not a cross-host, power-loss,
RAID/EC, or multi-writer scaling qualification. The report explicitly
suppresses a storage ratio because the two backend scopes differ.
