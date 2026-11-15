# READDIRPLUS entry reference validation (2026-11-16)

This candidate keeps the metadata for the item returned by
`directoryHandle.Readdirent` in the handle-owned `currentMeta` value and lets
the READDIRPLUS adapter format that value by pointer while `dir.mu` is held.
The previous path copied the complete `meta.Entry` through `currentEntry` and
the default `permissions.attr` path before writing `EntryOut`. The pointer is
never retained after the current item is consumed; the next `Readdirent`, seek,
mode switch, or release may overwrite it.

The candidate and base both used six fresh mounts per action, bbolt metadata,
100,000 files in one directory, one metadata benchmark worker, and the same
`benchmark-metadata` binary. The base was built from `407d949`; the candidate
contained only the entry-reference change.

| action | base SHA-256 | candidate SHA-256 | paired median | wins |
| --- | --- | --- | ---: | ---: |
| `readdir` | `2fe3cdd40995fd9939fc59c5cbfdde6cacd50049cbf905ede83210278cbeec66` | `f4108fe654e4a91ca2dc3171bf2f5f45293de15ab5b3c452e9e8d496e05c95f6` | +2.06% | 5/6 |
| `readdir-stat` | `2fe3cdd40995fd9939fc59c5cbfdde6cacd50049cbf905ede83210278cbeec66` | `f4108fe654e4a91ca2dc3171bf2f5f45293de15ab5b3c452e9e8d496e05c95f6` | +1.14% | 6/6 |

Raw paired rates are retained in
`/data1/cpfs-entryref-ab-r6-20261116/report.json`. Every case completed with
zero benchmark errors and zero queue, raw-pending, and queue-error counters
before and after the action. An isolated Go microbenchmark of the formatting
portion measured 14.7 ns/op with the pointer path versus 53.2 ns/op with the
value-copy path; both paths allocated zero bytes.

Focused `CGO_ENABLED=0 GOWORK=off go test ./export/fuse` passed before the
mount run. The real mount test was run only in fresh `/data1` directories;
the production `/cpfs` mount was not touched.

The plain `readdir` action does not enter READDIRPLUS attribute formatting, so
its paired result is a protocol control rather than evidence for this change.
