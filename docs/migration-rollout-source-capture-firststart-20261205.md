# MigrationRollout source capture with first-start state v11

`MigrationRollout` now has a versioned v11 bridge for the explicit combination
of an authenticated weighted source capture and a scoped HashiCorp first-start
transition. The initial durable state records the capture SHA, conversion
receipt identity, fresh bundle/seed digests, and the state8 transition intent.
The transition configuration uses digest schema v3, which adds the normalized
source-capture path while preserving the byte-compatible v2 digest for old
state8 records.

The capture is re-read and checked against the source manifest, native manifest,
membership/fence and conversion receipt before Status or any resumed Step. A
replacement capture therefore fails closed. v9/v10 remain the unscoped legacy
lanes; a legacy state cannot carry transition metadata.

This change only binds immutable evidence and version gates. It does not perform
operator drain/fence, weighted WAL/native conversion, cross-directory atomicity,
or cross-host/power-loss qualification. The existing hold, external lifecycle
commands and serving proof remain required.

Validation: `cmd/cluster` normal/race and `cmd/server` normal/race pass. The
new fixture uses a real weighted source capture, conversion receipt, fresh
member roots and transition image artifact; it verifies v11 creation and
capture replacement rejection.
