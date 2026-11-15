# READDIRPLUS batch parent-lock screen (2026-11-16)

The batch bridge was temporarily changed to retain the parent inode lock while locking children when the parent preceded every child in pointer order. This removed the second parent child-map lookup in the common profile path; pointer-reversed groups retained the ordered fallback. Focused and race tests passed. The six-round mounted comparison is [`/data1/cpfs-batch-parentlock-ab-r6-20261116/report.json`](/data1/cpfs-batch-parentlock-ab-r6-20261116/report.json), with 200,000 operations and zero errors per sample.

The candidate produced mixed results: `readdir` median **−1.56%** with 3/6 wins, and `readdir-stat` median **+0.36%** with 4/6 wins. The end-to-end result does not support the extra lock-state branch, so the implementation keeps the simpler sample/unlock/recheck sequence.
