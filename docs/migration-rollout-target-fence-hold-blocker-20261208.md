# Target fence / owner-hold blocker in the real started-rollback rehearsal (2026-12-08)

The Meta first-start→HashiCorp product-ELF conversion now reaches `serving`, so
the started-rollback CLI was driven from the same live fixture with the real
product binary. Three findings appeared in order; the first two are fixed, the
third is an architecture gap and remains OPEN.

## Fixed inputs

- The real `started-rollback-prepare` config requires
  `--hashicorp-source-membership`; the probe now materializes and passes the
  same membership evidence used by the conversion.
- Preparation required a `.rollback` inventory that a first rollback against a
  serving target does not have. It now falls back to the completed pre-start
  inventory, as recorded in
  [the baseline record](migration-rollout-started-rollback-target-baseline-20261208.md).

## Blocker: a fenced target cannot start a Meta owner-drain hold

The seeded HashiCorp Authority deliberately contains no migration fence
(`hashicorp_seed_history_verification` rejects a seeded image that carries one).
A started rollback therefore needs a **target-owned** fence: the same migration
identity, but `Source` equal to the current HashiCorp target cut. Installing it
through the product `migration-fence fence` action succeeds and quiesces the
target Files service first, which is the expected write barrier for a rollback.

`started-rollback-prepare` then reads that live fence and calls authenticated
`Begin`. `Begin` routes to the Meta owner-drain registry, whose session calls
`Files.Quiesce` before installing its local barrier and proof. That second
quiesce flushes metadata while the Authority is already fenced, so the write is
correctly rejected and the product returns:

```text
prepare started rollback artifacts: conflict: authority migration fence is active
```

The rejection is not a fixture or credential problem. It is the expected result
of two independent guarantees that are currently ordered incompatibly:

1. the Authority fence blocks every later metadata write; and
2. the Meta owner-drain session needs a fresh Files quiesce/proof before it can
   hold the barrier through End.

## Required direction

Establish the fence and the operation hold inside **one** native quiesce
barrier: the service drains and flushes first, then installs the target-owned
fence, then begins the exact token, and keeps the Files barrier held until End
(or restart recovery). An equivalent fallback is a fence-aware Meta quiesce
that can prove the runtime was already drained at the install cut without
performing a new write. Both preserve the existing rule that a confirmed write
is durable.

Rejected shortcuts:

- skipping `flushFilesystem` under a fence without proof that the state was
  already drained;
- installing the fence without the operation token and pretending `Begin`
  happened;
- using the source-side fence or a stopped source service as the live fence;
- removing or bypassing the failing probe test.

The probe remains opt-in via `COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1`; it is
not part of the default suite and currently stops at this boundary. Same-host
only; cross-host and power loss remain OPEN.

## Update: fence read barrier fixed, generation retirement is next

`authority.WithMigrationFenceRead` now lets the owner-drain `Files.Quiesce`
take a linearized read barrier under the exact installed fence; writes still
fail closed. The real product ELF therefore passes the former
`conflict: authority migration fence is active` boundary and now fails at:

```text
prepare started rollback artifacts: unavailable: migration owner drain generation is not registered
```

The Meta main loop retires the serving Files generation once the fence makes
the runtime inactive, so the fence-then-Begin order still cannot register a new
owner barrier. The remaining design requirement is an authenticated action that
installs the target-owned fence and begins the exact operation token **inside
one Files quiesce barrier**, before that generation retires, while the service
supplies the post-drain source cut instead of trusting a pre-quiesce sample.

See [the fenced read record](authority-fenced-owner-drain-read-20261208.md).
