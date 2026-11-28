# Direct snapshot proof direction check

A same-host, disk4-only direction check compared pure-Go `6a04b6c` with
`8e3c65b`. Both used the oldcmp profile at 1,000 objects, one SDK writer,
three Meta processes and three RF3 Data processes, identical payloads and
warmup, and reported zero failures. The baseline report SHA is
`992d0ab6aefe2d861dbc11290fc2bbfa453178b9c3c1474afc62bee53a4e1902`; the
candidate report SHA is
`a73fb4beab10fc44a049b339b531dcc245e0844a4391f1dea8f57ead67446028`.

The baseline measured 83.069 append ops/s and 98.617 write ops/s. The
candidate measured 85.215 append ops/s and 101.595 write ops/s (about +2.6%
and +3.0% in this single pair). This is a directional observation only: one
pair is insufficient to separate scheduler/filesystem noise from the removed
pre-drain RPC. It does not replace the formal 3×(1k/10k) qualification and
must not be generalized to other scales, multi-writer scaling, cross-host,
power-loss, RAID/EC, or production performance.

The candidate retained the forced direct snapshot proof and all RF3, lease,
CAS, quorum, native Sync, post-publication SyncMetadata and explicit Sync
boundaries. The failed CGO/default-environment attempt and an earlier
interrupted candidate report are retained as non-results and are excluded from
this observation.
