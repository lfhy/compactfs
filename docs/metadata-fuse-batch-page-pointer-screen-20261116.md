# READDIRPLUS batch page pointer screen (2026-11-16)

The batch path was changed temporarily to retain pointers into the directory attribute page instead of copying each `meta.Entry` into its bounded staging record. The candidate flushed before page reuse and retained the normal value-copy path for all non-batch handling; focused replay, buffer-boundary, seek and race tests passed. Its fresh six-round comparison is [`/data1/cpfs-batch-pageptr-ab-r6-20261116/report.json`](/data1/cpfs-batch-pageptr-ab-r6-20261116/report.json), using the same `/data1` raw/local bbolt 100,000-file setup and zero errors.

The candidate improved `readdir` by a paired median **2.46%** and `readdir-stat` by **0.80%**, with 4/6 wins in each. The first-page lifetime fence adds a page-reuse dependency while the end-to-end result remains below the adoption threshold, so the pointer candidate was withdrawn and the batch record keeps its stable value copy.
