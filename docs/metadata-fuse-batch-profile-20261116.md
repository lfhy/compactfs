# Current batched FUSE metadata profile (2026-11-16)

The post-batch binary was profiled on the same `/data1` raw/local bbolt volume with a 100,000-file directory, page size 256 and 30 `readdir-stat` passes. The benchmark completed 3,000,000 operations in 8.248 seconds at 363,711 ops/s with zero errors. The CPU profile is [`/data1/cpfs-profile-batch-latest-20261116.pprof`](/data1/cpfs-profile-batch-latest-20261116.pprof), and the measured run is [`/data1/cpfs-profile-batch-latest-20261116.json`](/data1/cpfs-profile-batch-latest-20261116.json).

The profile attributes about 11.7% cumulative CPU to the batched identity bridge, 10.1% to the metadata directory page path, 12.9% to FUSE request reads, and 9.8% to reply writes. Go scheduler work (`findRunnable`/`stealWork`) contributes about 26% cumulative CPU. A temporary go-fuse reader limit of 2 was compared with the default in [`/data1/cpfs-maxreaders2-ab-r6-20261116/report.json`](/data1/cpfs-maxreaders2-ab-r6-20261116/report.json): both workloads had only 3/6 wins, with medians of **+1.70%** for `readdir` and **+0.79%** for `readdir-stat`, so the default reader policy remains unchanged.

For the same reason, forcing go-fuse's Linux single-reader mode was tested in [`/data1/cpfs-singlereader-ab-r6-20261116/report.json`](/data1/cpfs-singlereader-ab-r6-20261116/report.json). It was slower in all six pairs, with medians of **−20.46%** and **−20.77%**; it is rejected.

A four-reader cap was also tested in [`/data1/cpfs-maxreaders4-ab-r6-20261116/report.json`](/data1/cpfs-maxreaders4-ab-r6-20261116/report.json). It won 3/6 pairs in both workloads, with medians of **−1.11%** and **+0.18%**, so it is not a stable replacement for the default.

This profile narrows the next work to protocol request/reply and scheduler behavior. It does not justify loosening metadata TTLs, directory cache flags, or consistency fences.
