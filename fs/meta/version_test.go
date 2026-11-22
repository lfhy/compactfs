package meta

import (
	"context"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestEntryVersionConditionalMutationsAcrossEngines(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			engine, ns := openHardlinkMetadata(t, options)

			temp := createHardlinkEntry(t, ns, 1, "temp", KindFile)
			live := createHardlinkEntry(t, ns, 1, "live", KindFile)
			live.Size = 7
			live.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("version")), RawSize: 7, StoredSize: 7, Codec: "raw"}}
			if err := ns.Update(ctx, live); err != nil {
				t.Fatal(err)
			}
			if err := ns.SetXattr(ctx, live.Inode, "user.revision", []byte("one"), XattrCreate); err != nil {
				t.Fatal(err)
			}

			stable, err := ns.EntryVersion(1, "live")
			if err != nil || stable.IsZero() || stable.Inode != live.Inode {
				t.Fatalf("initial version: %+v %v", stable, err)
			}
			again, err := ns.EntryVersion(1, "live")
			if err != nil || again != stable {
				t.Fatalf("version was not stable: first=%+v second=%+v err=%v", stable, again, err)
			}

			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine, ns = openHardlinkMetadata(t, options)
			reopened, err := ns.EntryVersion(1, "live")
			if err != nil || reopened != stable {
				t.Fatalf("version changed across reopen: before=%+v after=%+v err=%v", stable, reopened, err)
			}

			// Supplying the absent expectation for an existing destination must
			// reject before the source dentry or target inode is published.
			absent := EntryVersion{}
			if _, err := ns.RenameEntryWithPlan(ctx, 1, "temp", 1, "live", MutationPlan{Expected: &absent}); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("existing destination accepted absent expectation: %v", err)
			}
			assertVersionDentry(t, ns, "temp", temp.Inode)
			assertVersionDentry(t, ns, "live", live.Inode)

			// A successful compare-and-swap rename replaces exactly the observed
			// destination. The token snapshot remains usable even if an unrelated
			// source is created first.
			if _, err := ns.Create(ctx, 1, "unrelated", KindFile, 0o600, 0, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryWithPlan(ctx, 1, "temp", 1, "live", MutationPlan{Expected: &reopened}); err != nil {
				t.Fatal(err)
			}
			assertVersionDentry(t, ns, "live", temp.Inode)
			if _, err := ns.Lookup(1, "temp"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("rename left source name: %v", err)
			}
			if _, err := ns.Get(live.Inode); !errors.Is(err, ErrNotFound) {
				t.Fatalf("replaced target inode survived: %v", err)
			}

			// Changing either the target content or its link topology changes the
			// token. An old expectation must not overwrite the newer namespace.
			current, err := ns.EntryVersion(1, "live")
			if err != nil {
				t.Fatal(err)
			}
			if err := ns.SetXattr(ctx, temp.Inode, "user.revision", []byte("two"), XattrCreate); err != nil {
				t.Fatal(err)
			}
			changed, err := ns.EntryVersion(1, "live")
			if err != nil || changed == current {
				t.Fatalf("xattr update did not invalidate version: before=%+v after=%+v err=%v", current, changed, err)
			}
			staleSource, err := ns.Create(ctx, 1, "stale-source", KindFile, 0o600, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryWithPlan(ctx, 1, "stale-source", 1, "live", MutationPlan{Expected: &current}); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("stale rename expectation was accepted: %v", err)
			}
			assertVersionDentry(t, ns, "live", temp.Inode)
			assertVersionDentry(t, ns, "stale-source", staleSource.Inode)

			if _, err := ns.Link(ctx, temp.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			linked, err := ns.EntryVersion(1, "live")
			if err != nil || linked == changed {
				t.Fatalf("link topology did not invalidate version: before=%+v after=%+v err=%v", changed, linked, err)
			}

			if _, err := ns.RenameEntryFlagsWithPlan(ctx, 1, "stale-source", 1, "live", RenameExchange, MutationPlan{Expected: &linked}); !errors.Is(err, ErrRenameFlags) {
				t.Fatalf("exchange accepted a destination expectation: %v", err)
			}

			staleUnlink := linked
			if err := ns.SetXattr(ctx, temp.Inode, "user.revision", []byte("three"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.UnlinkWithPlan(ctx, 1, "live", UnlinkAny, MutationPlan{Expected: &staleUnlink}); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("stale unlink expectation was accepted: %v", err)
			}
			assertVersionDentry(t, ns, "live", temp.Inode)
			current, err = ns.EntryVersion(1, "live")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ns.UnlinkWithPlan(ctx, 1, "live", UnlinkAny, MutationPlan{Expected: &current}); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.Lookup(1, "live"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("conditional unlink left target: %v", err)
			}
			// The alias still owns the inode, so the successful conditional unlink
			// must not have deleted or confused the other name.
			if got, err := ns.Lookup(1, "alias"); err != nil || got.Inode != temp.Inode || got.Nlink != 1 {
				t.Fatalf("conditional unlink damaged alias: %+v %v", got, err)
			}
		})
	}
}

func TestEntryVersionSourceAndNonCanonicalTarget(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			target := createHardlinkEntry(t, ns, 1, "target", KindFile)
			if _, err := ns.Link(ctx, target.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			source := createHardlinkEntry(t, ns, 1, "source", KindFile)
			targetVersion, err := ns.EntryVersion(1, "alias")
			if err != nil || targetVersion.Inode != target.Inode {
				t.Fatalf("noncanonical target version: %+v err=%v", targetVersion, err)
			}
			sourceVersion, err := ns.EntryVersion(1, "source")
			if err != nil || sourceVersion.Inode != source.Inode {
				t.Fatalf("source version: %+v err=%v", sourceVersion, err)
			}
			if _, err := ns.RenameEntryWithPlan(ctx, 1, "source", 1, "alias", MutationPlan{Expected: &targetVersion, ExpectedSource: &sourceVersion}); err != nil {
				t.Fatalf("noncanonical target CAS: %v", err)
			}
			assertVersionDentry(t, ns, "alias", source.Inode)
			assertVersionDentry(t, ns, "target", target.Inode)
			if _, err := ns.Lookup(1, "source"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("source survived successful rename: %v", err)
			}

			stale := createHardlinkEntry(t, ns, 1, "stale", KindFile)
			staleVersion, err := ns.EntryVersion(1, "stale")
			if err != nil {
				t.Fatal(err)
			}
			if err := ns.SetXattr(ctx, stale.Inode, "user.changed", []byte("yes"), XattrCreate); err != nil {
				t.Fatal(err)
			}
			absent := EntryVersion{}
			replacement := createHardlinkEntry(t, ns, 1, "replacement", KindFile)
			if _, err := ns.RenameEntryWithPlan(ctx, 1, "stale", 1, "new", MutationPlan{Expected: &absent, ExpectedSource: &staleVersion}); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("stale source was published: %v", err)
			}
			assertVersionDentry(t, ns, "stale", stale.Inode)
			assertVersionDentry(t, ns, "replacement", replacement.Inode)
			if _, err := ns.Lookup(1, "new"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("stale source create-if-absent left destination: %v", err)
			}
			if _, err := ns.RenameEntryWithPlan(ctx, 1, "replacement", 1, "new", MutationPlan{Expected: &absent, ExpectedSource: &EntryVersion{}}); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("zero source expectation was accepted: %v", err)
			}

			gone := createHardlinkEntry(t, ns, 1, "gone", KindFile)
			goneVersion, err := ns.EntryVersion(1, "gone")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ns.Unlink(ctx, 1, "gone", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryWithPlan(ctx, 1, "gone", 1, "new", MutationPlan{Expected: &absent, ExpectedSource: &goneVersion}); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("missing observed source returned non-conflict: %v", err)
			}
			if _, err := ns.UnlinkWithPlan(ctx, 1, "gone", UnlinkAny, MutationPlan{Expected: &goneVersion}); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("missing observed unlink target returned non-conflict: %v", err)
			}
			if got, err := ns.Get(gone.Inode); !errors.Is(err, ErrNotFound) {
				t.Fatalf("missing CAS source was recreated: %+v err=%v", got, err)
			}
		})
	}
}

func TestEntryVersionMalformedExpectationDoesNotMutate(t *testing.T) {
	ctx := context.Background()
	_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, EngineBolt))
	source := createHardlinkEntry(t, ns, 1, "source", KindFile)
	target := createHardlinkEntry(t, ns, 1, "target", KindFile)
	bad := EntryVersion{Inode: target.Inode, Digest: "not-a-sha256"}
	if _, err := ns.RenameEntryWithPlan(ctx, 1, "source", 1, "target", MutationPlan{Expected: &bad}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("malformed version was accepted: %v", err)
	}
	assertVersionDentry(t, ns, "source", source.Inode)
	assertVersionDentry(t, ns, "target", target.Inode)
}

func TestEntryVersionAncestryRejectsMovedParent(t *testing.T) {
	ctx := context.Background()
	_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, EngineBolt))
	pub := createHardlinkEntry(t, ns, 1, "pub", KindDirectory)
	source := createHardlinkEntry(t, ns, pub.Inode, "source", KindFile)
	target := createHardlinkEntry(t, ns, pub.Inode, "target", KindFile)
	sourceVersion, err := ns.EntryVersion(pub.Inode, "source")
	if err != nil {
		t.Fatal(err)
	}
	targetVersion, err := ns.EntryVersion(pub.Inode, "target")
	if err != nil {
		t.Fatal(err)
	}
	pubVersion, err := ns.EntryVersion(1, "pub")
	if err != nil || pubVersion.Inode != pub.Inode {
		t.Fatalf("pub version: %+v err=%v", pubVersion, err)
	}
	ancestry := []DentryVersion{{Parent: 1, Name: "pub", Version: pubVersion}}

	// Move the observed directory. The numeric child dentries still exist under
	// the same inode, but the textual /pub path no longer reaches them.
	if _, err := ns.RenameEntryWithPlan(ctx, 1, "pub", 1, "oldpub", MutationPlan{}); err != nil {
		t.Fatal(err)
	}
	staleTarget := createHardlinkEntry(t, ns, 1, "replacement", KindFile)
	_, err = ns.RenameEntryWithPlan(ctx, pub.Inode, "source", pub.Inode, "target", MutationPlan{
		ExpectedSource: &sourceVersion,
		Expected:       &targetVersion,
		Ancestry:       ancestry,
	})
	if !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("moved parent accepted path CAS: %v", err)
	}
	assertVersionDentry(t, ns, "oldpub", pub.Inode)
	if got, err := ns.Lookup(pub.Inode, "source"); err != nil || got.Inode != source.Inode {
		t.Fatalf("stale path CAS moved source: %+v err=%v", got, err)
	}
	if got, err := ns.Lookup(pub.Inode, "target"); err != nil || got.Inode != target.Inode {
		t.Fatalf("stale path CAS replaced target: %+v err=%v", got, err)
	}
	if got, err := ns.Lookup(1, "replacement"); err != nil || got.Inode != staleTarget.Inode {
		t.Fatalf("unrelated target changed: %+v err=%v", got, err)
	}

	_, err = ns.UnlinkWithPlan(ctx, pub.Inode, "target", UnlinkAny, MutationPlan{Expected: &targetVersion, Ancestry: ancestry})
	if !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("moved parent accepted conditional unlink: %v", err)
	}
	if got, err := ns.Lookup(pub.Inode, "target"); err != nil || got.Inode != target.Inode {
		t.Fatalf("stale path unlink removed target: %+v err=%v", got, err)
	}

	if _, err := ns.RenameEntryFlagsWithPlan(ctx, pub.Inode, "source", pub.Inode, "target", RenameExchange, MutationPlan{ExpectedSource: &sourceVersion}); !errors.Is(err, ErrRenameFlags) {
		t.Fatalf("exchange accepted ExpectedSource: %v", err)
	}
}

func TestEntryVersionAncestryRequiresExactReachableChain(t *testing.T) {
	ctx := context.Background()
	_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, EngineBolt))
	outer := createHardlinkEntry(t, ns, 1, "outer", KindDirectory)
	inner := createHardlinkEntry(t, ns, outer.Inode, "inner", KindDirectory)
	source := createHardlinkEntry(t, ns, inner.Inode, "source", KindFile)
	_ = createHardlinkEntry(t, ns, inner.Inode, "target", KindFile)
	sourceVersion, err := ns.EntryVersion(inner.Inode, "source")
	if err != nil {
		t.Fatal(err)
	}
	targetVersion, err := ns.EntryVersion(inner.Inode, "target")
	if err != nil {
		t.Fatal(err)
	}
	outerVersion, err := ns.EntryVersion(1, "outer")
	if err != nil {
		t.Fatal(err)
	}
	innerVersion, err := ns.EntryVersion(outer.Inode, "inner")
	if err != nil {
		t.Fatal(err)
	}
	full := []DentryVersion{
		{Parent: 1, Name: "outer", Version: outerVersion},
		{Parent: outer.Inode, Name: "inner", Version: innerVersion},
	}
	if _, err := ns.RenameEntryWithPlan(ctx, inner.Inode, "source", inner.Inode, "target", MutationPlan{
		ExpectedSource: &sourceVersion,
		Expected:       &targetVersion,
		Ancestry:       full,
	}); err != nil {
		t.Fatalf("complete ancestry did not commit: %v", err)
	}
	if got, err := ns.Lookup(inner.Inode, "target"); err != nil || got.Inode != source.Inode {
		t.Fatalf("complete ancestry target: %+v err=%v", got, err)
	}

	second := createHardlinkEntry(t, ns, inner.Inode, "second", KindFile)
	secondVersion, err := ns.EntryVersion(inner.Inode, "second")
	if err != nil {
		t.Fatal(err)
	}
	currentInner, err := ns.EntryVersion(outer.Inode, "inner")
	if err != nil {
		t.Fatal(err)
	}
	partial := []DentryVersion{{Parent: outer.Inode, Name: "inner", Version: currentInner}}
	if _, err := ns.RenameEntryWithPlan(ctx, inner.Inode, "second", inner.Inode, "absent", MutationPlan{
		ExpectedSource: &secondVersion,
		Expected:       &EntryVersion{},
		Ancestry:       partial,
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("partial ancestry was accepted: %v", err)
	}
	if got, err := ns.Lookup(inner.Inode, "second"); err != nil || got.Inode != second.Inode {
		t.Fatalf("partial ancestry moved source: %+v err=%v", got, err)
	}
	if _, err := ns.Lookup(inner.Inode, "absent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partial ancestry created destination: %v", err)
	}

	other := createHardlinkEntry(t, ns, 1, "other", KindDirectory)
	otherVersion, err := ns.EntryVersion(1, "other")
	if err != nil {
		t.Fatal(err)
	}
	currentInner, err = ns.EntryVersion(outer.Inode, "inner")
	if err != nil {
		t.Fatal(err)
	}
	withExtra := append(append([]DentryVersion(nil), full...), DentryVersion{Parent: 1, Name: "other", Version: otherVersion})
	withExtra[1].Version = currentInner
	if _, err := ns.RenameEntryWithPlan(ctx, inner.Inode, "second", inner.Inode, "absent", MutationPlan{
		ExpectedSource: &secondVersion,
		Expected:       &EntryVersion{},
		Ancestry:       withExtra,
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("unrelated ancestry was accepted: %v", err)
	}
	if got, err := ns.Lookup(inner.Inode, "second"); err != nil || got.Inode != second.Inode {
		t.Fatalf("unrelated ancestry moved source: %+v err=%v", got, err)
	}
	if got, err := ns.Lookup(1, "other"); err != nil || got.Inode != other.Inode {
		t.Fatalf("unrelated ancestor changed: %+v err=%v", got, err)
	}
}

func assertVersionDentry(t *testing.T, ns *Namespace, name string, want uint64) {
	t.Helper()
	entry, err := ns.Lookup(1, name)
	if want == 0 {
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("dentry %q exists unexpectedly: %+v %v", name, entry, err)
		}
		return
	}
	if err != nil || entry.Inode != want {
		t.Fatalf("dentry %q: got=%+v want=%d err=%v", name, entry, want, err)
	}
}
