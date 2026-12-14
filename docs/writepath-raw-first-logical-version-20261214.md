# Raw-first representation CAS compatibility

The first disk-backed A/B exposed a real interaction: an asynchronous worker
replaced chunk 0 from `raw` to `gzip` while the next direct append held the
previous whole-inode version. The append was rejected even though the logical
bytes and raw hash were unchanged.

Raw-first direct plans now carry a private `compactfs-logical-v1:` token. The
token includes inode metadata, xattrs, each chunk hash/raw size and CDC
manifest, but not codec, stored size or placement locator. A background
compactor may therefore replace raw with gzip without invalidating a writer
that is publishing a different window or extending EOF. Legacy clients,
ordinary external writes and conditional namespace APIs retain the strict
representation-sensitive `ExternalVersion` behavior.

`TestRawFirstCompactionDoesNotConflictWithFollowingAppend` waits for a real
worker replacement before issuing the next full-chunk write; the logical token
test also proves that a different raw hash is still rejected. This changes no
volume-format field or wire payload and is limited to the explicit raw-first
capability. It does not qualify cross-host or formal performance behavior.
