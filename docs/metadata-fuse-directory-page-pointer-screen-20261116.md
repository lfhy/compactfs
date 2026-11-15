# Directory page pointer screen (2026-11-16)

The FUSE directory handle was screened for removing one bounded `meta.Entry` copy per READDIRPLUS item by returning a pointer directly into the current attribute page. The candidate kept the value-copy helper for other callers and invalidated the pointer on seek, mode changes, page reuse and release; focused and race tests passed.

The six-round fresh comparison is [`/data1/cpfs-direct-page-ab-r6-20261116/report.json`](/data1/cpfs-direct-page-ab-r6-20261116/report.json). It used the same `/data1` raw/local/bbolt mount and 100,000-file fixture. Paired medians were **+0.38%** for `readdir` and **−0.36%** for `readdir-stat`, both only 3/6 wins. The candidate was rejected as end-to-end noise and the existing stable `currentMeta` lifetime remains in production.
