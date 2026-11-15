# FUSE directory reply replay screen (2026-11-16)

The raw FUSE adapter keeps only the last wire reply's offset and name for a partial READDIR replay. A candidate replaced the retained `gofuse.DirEntry` with that two-field value, avoiding storage of inode and mode that replay never reads. The candidate preserved the same rewind and cursor behavior in focused and race tests.

The six-round fresh comparison used the same bridge and metadata-page candidates on `/data1`, raw/local/bbolt, one 100,000-file directory, page size 256, and checked every queue/raw/error counter. The raw report is [`/data1/cpfs-response-ab-r6-20261116/report.json`](/data1/cpfs-response-ab-r6-20261116/report.json). The candidate's paired median was **+2.00%** for `readdir` and **+0.81%** for `readdir-stat`; it was therefore rejected and the production source retains the original `gofuse.DirEntry` response record.
