# direct.commit single-object validation fast path

The ordinary fixed-window `direct.commit` path commonly owns exactly one published immutable object. Its reference validation now compares leaves directly against that one `chunk.Ref` instead of allocating a `map[chunk.Ref]struct{}`. Append and multi-object plans retain the existing map lookup, and unpublished or empty object sets still reject references.

The fast path changes only local validation work. It preserves canonical reference checks, codec verification, lease admission, namespace CAS, Authority quorum, Data RF3, and Sync confirmation. No end-to-end throughput qualification is claimed.
