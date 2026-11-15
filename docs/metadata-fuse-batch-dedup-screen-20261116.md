# READDIRPLUS batch duplicate pass removal (2026-11-16)

The bridge already sorts and suppresses duplicate inode pointers in `lockNodes`, including hard-link aliases. The batch path therefore no longer performs a second O(n²) pointer de-duplication pass before locking; the request window remains bounded and alias registration semantics are unchanged. Focused and race tests cover aliases, replacement, lookup counts and FORGET ownership.

The six-round mounted comparison is [`/data1/cpfs-batch-nodedup-ab-r6-20261116/report.json`](/data1/cpfs-batch-nodedup-ab-r6-20261116/report.json), with zero errors and 200,000 operations per sample. `readdir` improved by a paired median **1.68%** in 3/6 pairs; `readdir-stat` improved **0.94%** in 5/6 pairs. This is a small low-risk cleanup and does not establish XFS parity.
