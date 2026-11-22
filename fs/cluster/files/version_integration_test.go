package files

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

func createRemoteVersionFile(t *testing.T, ctx context.Context, client *Client, name string, data []byte) meta.Entry {
	t.Helper()
	file, err := client.CreateData(ctx, 1, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, data, 0); err != nil {
		_ = file.Close(ctx)
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		_ = file.Close(ctx)
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	entry, err := client.Lookup(ctx, 1, name)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func readRemoteVersionFile(t *testing.T, ctx context.Context, client *Client, name string, size int) []byte {
	t.Helper()
	entry, err := client.Lookup(ctx, 1, name)
	if err != nil {
		t.Fatal(err)
	}
	file, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	data := make([]byte, size)
	if n, err := file.ReadAt(ctx, data, 0); err != nil || n != size {
		t.Fatalf("read %q: n=%d err=%v", name, n, err)
	}
	return data
}

func requireVersionConflict(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, meta.ErrVersionConflict) || !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("expected version conflict/ESTALE, got %v", err)
	}
}

func TestRemoteEntryVersionCASPublishesOnlyObservedTarget(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staging=%t", staged), func(t *testing.T) {
			fixture := newIntegrationFixture(t, t.TempDir(), staged, 4096)
			one, two := fixture.dial("writer", nil), fixture.dial("writer", nil)
			if !one.info.EntryVersioning {
				t.Fatal("server did not advertise entry versioning")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			target := createRemoteVersionFile(t, ctx, one, "target", []byte("old!"))
			source := createRemoteVersionFile(t, ctx, one, "source", []byte("new!"))
			sourceVersion, err := one.EntryVersion(ctx, 1, "source")
			if err != nil || sourceVersion.Inode != source.Inode {
				t.Fatalf("source version: %+v err=%v", sourceVersion, err)
			}
			observed, err := one.EntryVersion(ctx, 1, "target")
			if err != nil || observed.Inode != target.Inode {
				t.Fatalf("target version: %+v err=%v", observed, err)
			}

			// A different writer changes only the target's metadata. Publication
			// of the already-synced source must fail without moving either name.
			if err := two.SetXattr(ctx, target.Inode, "user.concurrent", []byte("winner"), meta.XattrCreate); err != nil {
				t.Fatal(err)
			}
			requireVersionConflict(t, one.RenameEntryCAS(ctx, 1, "source", 1, "target", sourceVersion, observed))
			if got := readRemoteVersionFile(t, ctx, two, "target", 4); string(got) != "old!" {
				t.Fatalf("stale CAS changed target: %q", got)
			}
			if got := readRemoteVersionFile(t, ctx, two, "source", 4); string(got) != "new!" {
				t.Fatalf("stale CAS moved source: %q", got)
			}

			current, err := two.EntryVersion(ctx, 1, "target")
			if err != nil || current == observed {
				t.Fatalf("xattr did not advance token: before=%+v after=%+v err=%v", observed, current, err)
			}
			if err := one.RenameEntryCAS(ctx, 1, "source", 1, "target", sourceVersion, current); err != nil {
				t.Fatal(err)
			}
			if _, err := one.Lookup(ctx, 1, "source"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("successful publish left source: %v", err)
			}
			if got := readRemoteVersionFile(t, ctx, two, "target", 4); string(got) != "new!" {
				t.Fatalf("published target: %q", got)
			}
			if source.Inode == target.Inode {
				t.Fatal("test fixture unexpectedly reused inode")
			}

			staleSource := createRemoteVersionFile(t, ctx, one, "stale-source", []byte("stale"))
			staleSourceVersion, err := one.EntryVersion(ctx, 1, "stale-source")
			if err != nil {
				t.Fatal(err)
			}
			if err := two.SetXattr(ctx, staleSource.Inode, "user.changed", []byte("yes"), meta.XattrCreate); err != nil {
				t.Fatal(err)
			}
			requireVersionConflict(t, one.RenameEntryCAS(ctx, 1, "stale-source", 1, "absent-target", staleSourceVersion, meta.EntryVersion{}))
			if _, err := one.Lookup(ctx, 1, "absent-target"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("stale source created destination: %v", err)
			}
			if got := readRemoteVersionFile(t, ctx, two, "stale-source", 5); string(got) != "stale" {
				t.Fatalf("stale source was moved: %q", got)
			}
		})
	}
}

func TestRemoteRenamePreflightDoesNotCreateSetattrHistory(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 4096, true)
	client := fixture.dial("writer", nil)
	renamer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	entry := createRemoteVersionFile(t, ctx, client, "history-source", []byte("payload"))
	holder, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close(ctx)
	if fixture.server.files[entry.Inode] == nil {
		t.Fatal("rename source was not cached by the server")
	}
	before, err := fixture.storage.HistoryVersions(ctx, meta.HistoryQuery{Inode: entry.Inode, Limit: 64})
	if err != nil {
		t.Fatal(err)
	}
	if err := renamer.RenameEntry(ctx, 1, "history-source", 1, "history-renamed"); err != nil {
		t.Fatal(err)
	}
	after, err := fixture.storage.HistoryVersions(ctx, meta.HistoryQuery{Inode: entry.Inode, Limit: 64})
	if err != nil {
		t.Fatal(err)
	}
	if len(after) <= len(before) {
		t.Fatalf("rename did not record its own history: before=%d after=%d", len(before), len(after))
	}
	for _, version := range after {
		if version.Operation == "setattr" {
			t.Fatalf("rename preflight recorded a synthetic setattr history: %+v", version)
		}
	}
}

func TestRemoteEntryVersionReplacementHasOneWinner(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 4096)
	one, two := fixture.dial("writer", nil), fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	createRemoteVersionFile(t, ctx, one, "target", []byte("old!"))
	createRemoteVersionFile(t, ctx, one, "first", []byte("one!"))
	createRemoteVersionFile(t, ctx, two, "second", []byte("two!"))
	observed, err := one.EntryVersion(ctx, 1, "target")
	if err != nil {
		t.Fatal(err)
	}
	first, err := one.EntryVersion(ctx, 1, "first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := two.EntryVersion(ctx, 1, "second")
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	results := make(chan struct {
		name string
		err  error
	}, 2)
	var wg sync.WaitGroup
	for _, job := range []struct {
		client  *Client
		name    string
		version meta.EntryVersion
	}{{one, "first", first}, {two, "second", second}} {
		wg.Add(1)
		go func(client *Client, name string, version meta.EntryVersion) {
			defer wg.Done()
			<-start
			results <- struct {
				name string
				err  error
			}{name, client.RenameEntryCAS(ctx, 1, name, 1, "target", version, observed)}
		}(job.client, job.name, job.version)
	}
	close(start)
	wg.Wait()
	close(results)
	winner := ""
	for result := range results {
		if result.err == nil {
			if winner != "" {
				t.Fatalf("both replacement CAS operations succeeded: %s and %s", winner, result.name)
			}
			winner = result.name
			continue
		}
		requireVersionConflict(t, result.err)
	}
	if winner == "" {
		t.Fatal("no replacement CAS operation succeeded")
	}
	loser := "second"
	want := "one!"
	if winner == "second" {
		loser = "first"
		want = "two!"
	}
	if got := readRemoteVersionFile(t, ctx, one, "target", 4); string(got) != want {
		t.Fatalf("replacement winner %q published %q", winner, got)
	}
	unexpected := "one!"
	if want == "one!" {
		unexpected = "two!"
	}
	if got := readRemoteVersionFile(t, ctx, two, loser, 4); string(got) != unexpected {
		t.Fatalf("losing source %q was disturbed: %q", loser, got)
	}
}

func TestRemoteEntryVersionPathCASCommitsCompleteNestedAncestry(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 4096)
	client := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	createDir := func(parent uint64, name string) meta.Entry {
		t.Helper()
		entry, err := client.Create(ctx, parent, name, meta.KindDirectory, 0o755, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	createFile := func(parent uint64, name, contents string) meta.Entry {
		t.Helper()
		file, err := client.CreateData(ctx, parent, name, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, []byte(contents), 0); err != nil {
			_ = file.Close(ctx)
			t.Fatal(err)
		}
		if err := file.Sync(ctx, true); err != nil {
			_ = file.Close(ctx)
			t.Fatal(err)
		}
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
		entry, err := client.Lookup(ctx, parent, name)
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	ancestry := func(outer meta.Entry) []meta.DentryVersion {
		t.Helper()
		outerVersion, err := client.EntryVersion(ctx, 1, "outer")
		if err != nil {
			t.Fatal(err)
		}
		innerVersion, err := client.EntryVersion(ctx, outer.Inode, "inner")
		if err != nil {
			t.Fatal(err)
		}
		return []meta.DentryVersion{
			{Parent: 1, Name: "outer", Version: outerVersion},
			{Parent: outer.Inode, Name: "inner", Version: innerVersion},
		}
	}

	outer := createDir(1, "outer")
	inner := createDir(outer.Inode, "inner")
	source := createFile(inner.Inode, "source", "new!")
	_ = createFile(inner.Inode, "target", "old!")
	sourceVersion, err := client.EntryVersion(ctx, inner.Inode, "source")
	if err != nil {
		t.Fatal(err)
	}
	targetVersion, err := client.EntryVersion(ctx, inner.Inode, "target")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RenameEntryPathCAS(ctx, inner.Inode, "source", inner.Inode, "target", sourceVersion, targetVersion, ancestry(outer)); err != nil {
		t.Fatalf("complete nested ancestry: %v", err)
	}
	published, err := client.Lookup(ctx, inner.Inode, "target")
	if err != nil || published.Inode != source.Inode {
		t.Fatalf("nested path publish target: %+v err=%v", published, err)
	}
	if got := readRemoteVersionFileAt(t, ctx, client, inner.Inode, "target", 4); string(got) != "new!" {
		t.Fatalf("nested path publish: %q", got)
	}
	if got, err := client.Lookup(ctx, inner.Inode, "source"); err == nil {
		t.Fatalf("nested path publish left source: %+v", got)
	}

	current, err := client.EntryVersion(ctx, inner.Inode, "target")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.UnlinkEntryPathCAS(ctx, inner.Inode, "target", meta.UnlinkAny, current, ancestry(outer)); err != nil {
		t.Fatalf("complete nested ancestry unlink: %v", err)
	}
	if _, err := client.Lookup(ctx, inner.Inode, "target"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("nested path unlink left target: %v", err)
	}
}

func TestRemoteEntryVersionPathCASRejectsMovedAncestor(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 4096)
	one, two := fixture.dial("writer", nil), fixture.dial("writer", nil)
	if !one.info.EntryPathVersioning {
		t.Fatal("server did not advertise path-guarded entry versioning")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pub, err := one.Create(ctx, 1, "pub", meta.KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	source, err := one.CreateData(ctx, pub.Inode, "source", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.WriteAt(ctx, []byte("new!"), 0); err != nil {
		t.Fatal(err)
	}
	if err := source.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(ctx); err != nil {
		t.Fatal(err)
	}
	target, err := one.CreateData(ctx, pub.Inode, "target", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.WriteAt(ctx, []byte("old!"), 0); err != nil {
		t.Fatal(err)
	}
	if err := target.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(ctx); err != nil {
		t.Fatal(err)
	}
	sourceVersion, err := one.EntryVersion(ctx, pub.Inode, "source")
	if err != nil {
		t.Fatal(err)
	}
	targetVersion, err := one.EntryVersion(ctx, pub.Inode, "target")
	if err != nil {
		t.Fatal(err)
	}
	pubVersion, err := one.EntryVersion(ctx, 1, "pub")
	if err != nil || pubVersion.Inode != pub.Inode {
		t.Fatalf("pub version: %+v err=%v", pubVersion, err)
	}
	ancestry := []meta.DentryVersion{{Parent: 1, Name: "pub", Version: pubVersion}}

	// Another writer moves the resolved directory. The numeric child names are
	// unchanged, so the final dentry tokens alone cannot detect this.
	if err := two.Rename(ctx, pub.Inode, 1, "oldpub"); err != nil {
		t.Fatal(err)
	}
	requireVersionConflict(t, one.RenameEntryPathCAS(ctx, pub.Inode, "source", pub.Inode, "target", sourceVersion, targetVersion, ancestry))
	if got := readRemoteVersionFileAt(t, ctx, two, pub.Inode, "source", 4); string(got) != "new!" {
		t.Fatalf("stale path CAS moved source: %q", got)
	}
	if got := readRemoteVersionFileAt(t, ctx, two, pub.Inode, "target", 4); string(got) != "old!" {
		t.Fatalf("stale path CAS replaced target: %q", got)
	}
	moved, err := two.Lookup(ctx, 1, "oldpub")
	if err != nil || moved.Inode != pub.Inode {
		t.Fatalf("directory move: %+v err=%v", moved, err)
	}

	// Conditional unlink applies the same ancestry guard.
	requireVersionConflict(t, one.UnlinkEntryPathCAS(ctx, pub.Inode, "target", meta.UnlinkAny, targetVersion, ancestry))
	if got := readRemoteVersionFileAt(t, ctx, two, pub.Inode, "target", 4); string(got) != "old!" {
		t.Fatalf("stale path unlink removed target: %q", got)
	}
}

func readRemoteVersionFileAt(t *testing.T, ctx context.Context, client *Client, parent uint64, name string, size int) []byte {
	t.Helper()
	entry, err := client.Lookup(ctx, parent, name)
	if err != nil {
		t.Fatal(err)
	}
	file, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	data := make([]byte, size)
	if n, err := file.ReadAt(ctx, data, 0); err != nil || n != size {
		t.Fatalf("read %q: n=%d err=%v", name, n, err)
	}
	return data
}

func TestRemoteEntryVersionCASHasOneWinnerAndHonorsSameInodeToken(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 4096)
	one, two := fixture.dial("writer", nil), fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	first := createRemoteVersionFile(t, ctx, one, "first", []byte("one!"))
	second := createRemoteVersionFile(t, ctx, two, "second", []byte("two!"))
	firstVersion, err := one.EntryVersion(ctx, 1, "first")
	if err != nil {
		t.Fatal(err)
	}
	secondVersion, err := two.EntryVersion(ctx, 1, "second")
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan struct {
		name string
		err  error
	}, 2)
	var wg sync.WaitGroup
	for _, job := range []struct {
		client  *Client
		name    string
		version meta.EntryVersion
	}{{one, "first", firstVersion}, {two, "second", secondVersion}} {
		wg.Add(1)
		go func(client *Client, name string, version meta.EntryVersion) {
			defer wg.Done()
			<-start
			err := client.RenameEntryCAS(ctx, 1, name, 1, "published", version, meta.EntryVersion{})
			results <- struct {
				name string
				err  error
			}{name, err}
		}(job.client, job.name, job.version)
	}
	close(start)
	wg.Wait()
	close(results)
	winner := ""
	for result := range results {
		if result.err == nil {
			if winner != "" {
				t.Fatalf("both create-if-absent CAS operations succeeded: %s and %s", winner, result.name)
			}
			winner = result.name
			continue
		}
		requireVersionConflict(t, result.err)
	}
	if winner == "" {
		t.Fatal("no create-if-absent CAS operation succeeded")
	}
	published, err := one.Lookup(ctx, 1, "published")
	if err != nil {
		t.Fatal(err)
	}
	if winner == "first" && published.Inode != first.Inode || winner == "second" && published.Inode != second.Inode {
		t.Fatalf("published inode %d does not belong to winner %q", published.Inode, winner)
	}
	loser := "second"
	if winner == "second" {
		loser = "first"
	}
	if _, err := two.Lookup(ctx, 1, loser); err != nil {
		t.Fatalf("losing source was disturbed: %v", err)
	}

	// A conditional rename of two hard links to the same inode is a metadata
	// no-op, but it still must compare the client-observed destination token.
	if _, err := one.Link(ctx, published.Inode, 1, "alias"); err != nil {
		t.Fatal(err)
	}
	observed, err := one.EntryVersion(ctx, 1, "published")
	if err != nil {
		t.Fatal(err)
	}
	if err := two.SetXattr(ctx, published.Inode, "user.changed", []byte("yes"), meta.XattrCreate); err != nil {
		t.Fatal(err)
	}
	aliasCurrent, err := one.EntryVersion(ctx, 1, "alias")
	if err != nil {
		t.Fatal(err)
	}
	requireVersionConflict(t, one.RenameEntryCAS(ctx, 1, "alias", 1, "published", aliasCurrent, observed))
	for _, name := range []string{"alias", "published"} {
		if entry, err := one.Lookup(ctx, 1, name); err != nil || entry.Inode != published.Inode {
			t.Fatalf("stale same-inode CAS moved %q: %+v err=%v", name, entry, err)
		}
	}
	current, err := one.EntryVersion(ctx, 1, "published")
	if err != nil {
		t.Fatal(err)
	}
	if err := one.RenameEntryCAS(ctx, 1, "alias", 1, "published", aliasCurrent, current); err != nil {
		t.Fatalf("current same-inode no-op CAS: %v", err)
	}
	for _, name := range []string{"alias", "published"} {
		if entry, err := one.Lookup(ctx, 1, name); err != nil || entry.Inode != published.Inode {
			t.Fatalf("same-inode no-op lost %q: %+v err=%v", name, entry, err)
		}
	}
}

func TestRemoteConditionalUnlinkAndTokenSurviveReconnect(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 4096)
	client := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	entry := createRemoteVersionFile(t, ctx, client, "victim", []byte("body"))
	observed, err := client.EntryVersion(ctx, 1, "victim")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.SetXattr(ctx, entry.Inode, "user.newer", []byte("yes"), meta.XattrCreate); err != nil {
		t.Fatal(err)
	}
	requireVersionConflict(t, client.UnlinkEntryCAS(ctx, 1, "victim", meta.UnlinkAny, observed))
	if _, err := client.Lookup(ctx, 1, "victim"); err != nil {
		t.Fatalf("stale conditional unlink removed victim: %v", err)
	}
	observed, err = client.EntryVersion(ctx, 1, "victim")
	if err != nil {
		t.Fatal(err)
	}

	client.connectionMu.RLock()
	rpc := client.rpc
	client.connectionMu.RUnlock()
	if err := rpc.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := client.EntryVersion(ctx, 1, "victim")
	if err != nil {
		t.Fatal(err)
	}
	if after != observed {
		t.Fatalf("reconnect changed token: before=%+v after=%+v", observed, after)
	}
	if !client.info.EntryVersioning {
		t.Fatal("reconnect lost entry-version capability")
	}
	if err := client.UnlinkEntryCAS(ctx, 1, "victim", meta.UnlinkAny, after); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Lookup(ctx, 1, "victim"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("conditional unlink left victim: %v", err)
	}
}
