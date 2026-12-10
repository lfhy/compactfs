# Publish-close batch reservation ownership on definite no-proposal failures

Date: 2026-12-11

## Symptom

The opt-in scalar publish-close coalescer can group several independent
`direct.publish_commit_close` requests into one bounded placement batch. When
the shared batch is refused before any Authority proposal, the coalescer
deliberately retries every member through its per-request scalar lane so one
stale caller cannot fail an unrelated valid file.

A K=8 crash-prefix run under `-race` exposed that this retry could not work:
the scalar lane failed with

```text
coalesced final: placement changed during maintenance: input/output error
```

and the placement planning debug showed the first member's upload reservation
was already gone. The crash-helper's exact-range guard had rejected the whole
group **before** the Authority commit because the group contained five rather
than eight final requests. No mapping was proposed, yet the five reservations
were consumed.

## Root cause

`Store.publishBatchMode` installed one unconditional deferred loop that called
`releasePublicationReservation` for every input. That is correct after the
command range has been handed to the Authority, because the prepared plans must
never be reused once a proposal may exist. It is wrong for a definite
no-proposal outcome: planning or the dependency extender can fail before any
command reaches the committer, and the coalescer still owns each caller for its
independent scalar retry.

## Fix

The reservation release is now conditional on the planning result:

- a successful command range sets the release flag immediately before the
  commands are returned to the Authority committer;
- the exact canonical no-op case releases its reservations because the object
  is already published;
- planning, admission or dependency failures before that point retain every
  reservation for the caller's retry;
- explicit `Abort`/`ReleasePrepared` and lease teardown still release retained
  reservations, so a caller that does not retry cannot leak capacity.

No wire, volume, Sync, RF3, lease/fence/CAS, receipt or confirmation boundary
changed.

## Regression

`TestScalarPublishCloseCoalescerPlanRejectionKeepsValidReservation` prepares
two independent sessions, corrupts only the server-side prepared volume epoch
of the second item after both receipts verify, and releases both scalar finals
together. The shared batch fails at placement planning before any proposal; the
valid item must still become `durable_closed` through the scalar fallback, and
the broken item must stay rejected with EIO and no placement record.

- Without the fix the valid item fails with
  `placement changed during maintenance: input/output error`.
- With the fix: normal `-count=5` PASS (2.946s), focused `-race` `-count=2`
  PASS (2.737s).
- Full `./fs/cluster/placement` package PASS (14.854s).

This is same-host fixture evidence. It is not cross-host, physical power-loss,
24-hour or formal performance evidence, and the write-path default remains off.

