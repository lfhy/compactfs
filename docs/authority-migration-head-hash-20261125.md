# Authority migration cut head hash width

`Authority.Entry.Hash` is currently the 32-character lowercase hex encoding of
an xxh3-128 digest. The migration manifest had required a 64-character
`source.head_hash`, which made every non-empty live cut impossible to plan even
though the journal and stable-cut checks used the 32-character value.

Migration manifest version 1 now accepts the runtime 32-character form and
the previously documented 64-character lowercase form. The hash remains part
of `SourceDigest` and the deterministic migration ID, so changing it still
creates a different migration identity. Empty cuts continue to require an
empty hash, and other lengths or non-lowercase values fail closed.

This is a manifest validation compatibility fix. It does not change the
Authority journal hash, volume format, write confirmation, or migration
fencing boundary.
