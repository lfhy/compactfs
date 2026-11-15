# READDIRPLUS batch window screen (2026-11-16)

The adopted existing-dentry bridge path uses a 24-entry window. A 48-entry candidate was tested against the same implementation with stack scratch storage, using the same `/data1` volume, raw/local worker, bbolt, page size 256, a 100,000-file directory and two passes per sample. The six-round fresh comparison is [`/data1/cpfs-batch48-ab-r6-20261116/report.json`](/data1/cpfs-batch48-ab-r6-20261116/report.json); every sample completed 200,000 operations with zero errors.

The 48-entry candidate was slower in all six pairs: `readdir` median **−5.05%**, and `readdir-stat` median **−4.27%**. Holding more parent and child inode locks and sorting the larger group outweighed the reduction in bridge calls, so the product window remains 24 entries.
