# HashiCorp → weighted reverse genesis (offline primitive)

Date: 2026-12-10

## Scope

This record adds the first fail-closed reverse-migration primitive after the
started-rollback source-stability gate. It converts one **stopped** HashiCorp
target Authority cut into a fresh weighted Authority journal and weighted Raft
group. It deliberately does not resume the original weighted source, start any
serving process, copy Data objects or declare production default cutover.

The original weighted source remains byte-identical, stopped and fenced. The
HashiCorp target may contain post-cut writes; the reverse path keeps those
writes by replaying the target journal, not by clearing the source fence.

## API and artifacts

Implemented in `fs/cluster/authority/hashicorp_reverse_genesis.go`:

- `InspectHashiCorpReverseCut(io.Reader)` reads a complete Authority database
  export and requires:
  - `hashicorp-raft` v1, stable `last=committed=applied`, `pending=false`,
    `ready=false`, `active=false`;
  - journal sequences `1..N` with exact previous-hash links, entry hashes and
    state head hash;
  - domain maxima that exactly match `DomainApplied`;
  - no active deletion fence or serving drain. An active migration fence is
    recorded by bucket digest and retired only in the new copy because the
    destination is a new weighted group, not the target.
- `PrepareHashiCorpWeightedGenesis(io.Reader, destination, options)` publishes:
  - converted `authority.db` with the same journal, head hash and domain
    watermarks but a new weighted identity/epoch/incarnation;
  - weighted `authority-engine.json`;
  - fresh weighted Raft state from the existing
    `InitializeWeightedRaftFromAuthority`;
  - v2 `authority-reverse-genesis.json` binding source engine/cut/head,
    journal and control bucket digests, destination identity, Raft group and
    bounded replay options.
- `ValidateHashiCorpReverseManifest` re-reads the canonical manifest and checks
  its self-digest, cut stability, source engine and destination identity.

The destination intentionally contains **no native databases**. Callers must
open empty namespace/placement/writerlease (and any other registered) native
DBs and let weighted replay rebuild the exact target cut. Copying target native
DBs would double-apply the journal and is rejected by design.

## Real evidence

The retained real four-member started-rollback target was used as an opt-in
artifact:

```text
/srv/compactfs-xfs/disk4/startedrb-source-20261210g.n0bCx0/meta-first-start-serving-3010315024/started-rollback-quarantine/meta-1/authority.db
```

`TestHashiCorpReverseRetainedTargetCut` reported:

```text
retained reverse cut applied=47 domains=map[namespace:46 placement:45 writer-lease:47] entry_count=47 head=020646147c05f02974d39e71b2f13b95
PASS 1.54s
```

The same run opened the converted destination as a weighted Authority with
three empty in-memory native domains and replayed to `applied=47` with matching
domain watermarks. This proves the real target journal, hash chain and cut can
be reconstructed through weighted genesis. It does **not** prove native
database equivalence, Data object readback or serving.

Synthetic tests cover committed/aborted history, byte-stable source input,
manifest digest tampering, repeated destination publication, weighted source,
pending cut, serving source, active deletion fence and tampered head.
Focused race passed in `2.290s`; the full `fs/cluster/authority` package passed
in `152.074s`.

## Boundary

Same-host offline artifact only. The target was stopped; no live serving,
native DB replay readback, Data RF3 object readback, started-rollback
composition, cross-host, physical power loss, 24-hour retention or formal
performance qualification is claimed. The operator CLI and real-process
prepare SIGKILL boundary are recorded in
[authority-hashicorp-reverse-cli-20261210.md](authority-hashicorp-reverse-cli-20261210.md).
The next gates are:

1. real empty native DBs and byte-for-byte file readback from target post-cut
   writes;
2. two coordinator SIGKILL windows around native replay/serving and restart;
3. the single migration → HashiCorp serving → started-rollback → reverse →
   weighted lifecycle.
