package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func newHashiCorpTargetStopIntentTestDir(t testing.TB) string {
	t.Helper()
	root := "/srv/compactfs-xfs/disk4"
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(root, "compactfs-target-stop-intent-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func hashicorpTargetStopIntentTestTarget(t testing.TB) HashiCorpTargetManifest {
	t.Helper()
	target := HashiCorpTargetManifest{
		Format: hashicorpTargetManifestFormat, FormatVersion: hashicorpTargetManifestVersion,
		MigrationID: strings.Repeat("a", 32), ClusterID: "cluster-stop-intent", GroupID: "group-stop-intent",
		Generation: 4, Epoch: 7, Members: targetManifestMembers(),
		CreatedAt: time.Date(2026, 12, 6, 8, 9, 10, 0, time.UTC).Format(time.RFC3339),
	}
	sort.Slice(target.Members, func(i, j int) bool { return target.Members[i].NodeID < target.Members[j].NodeID })
	var err error
	target.TargetDigest, err = hashicorpTargetDigest(target)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		t.Fatal(err)
	}
	return target
}

func TestHashiCorpTargetStopIntentRoundTripAndBinding(t *testing.T) {
	target := hashicorpTargetStopIntentTestTarget(t)
	rolloutID := strings.Repeat("b", 32)
	fence := strings.Repeat("c", 64)
	requested := time.Date(2026, 12, 6, 8, 11, 12, 0, time.UTC)
	intent, err := BuildHashiCorpTargetStopIntent(target, rolloutID, fence, "node-b", requested)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := MarshalHashiCorpTargetStopIntent(intent)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 || !bytes.Equal(raw, mustMarshalJSON(t, intent)) {
		t.Fatalf("marker is not canonical: %s", raw)
	}
	digest, err := HashiCorpTargetStopIntentSHA256(intent)
	if err != nil || len(digest) != 64 {
		t.Fatalf("intent digest=%q err=%v", digest, err)
	}
	dir := newHashiCorpTargetStopIntentTestDir(t)
	if err := PublishHashiCorpTargetStopIntent(dir, intent); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetStopIntent(HashiCorpTargetStopIntentPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if loaded != intent {
		t.Fatalf("loaded intent=%+v want=%+v", loaded, intent)
	}
	loadedWithDigest, loadedRaw, loadedDigest, err := loadHashiCorpTargetStopIntentWithDigest(HashiCorpTargetStopIntentPath(dir))
	if err != nil {
		t.Fatalf("load intent with digest: %v", err)
	}
	if loadedWithDigest != intent || !bytes.Equal(loadedRaw, raw) || loadedDigest != digest {
		t.Fatalf("loaded canonical bytes/digest differ: intent=%+v raw=%q digest=%q", loadedWithDigest, loadedRaw, loadedDigest)
	}
	inspected, err := InspectHashiCorpTargetStopIntent(HashiCorpTargetStopIntentPath(dir), target, rolloutID, fence, "node-b")
	if err != nil || inspected != intent {
		t.Fatalf("inspect=%+v err=%v want=%+v", inspected, err, intent)
	}
	if err := PublishHashiCorpTargetStopIntent(dir, intent); err != nil {
		t.Fatalf("exact retry: %v", err)
	}
	fork := intent
	fork.FenceSHA256 = strings.Repeat("d", 64)
	if err := PublishHashiCorpTargetStopIntent(dir, fork); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed intent err=%v, want ErrMigrationFork", err)
	}
}

func TestHashiCorpTargetStopIntentRejectsInvalidBindings(t *testing.T) {
	target := hashicorpTargetStopIntentTestTarget(t)
	cases := []struct {
		name                   string
		rollout, fence, member string
	}{
		{"rollout", "bad", strings.Repeat("c", 64), "node-a"},
		{"fence", strings.Repeat("b", 32), "not-hex", "node-a"},
		{"member", strings.Repeat("b", 32), strings.Repeat("c", 64), "missing"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildHashiCorpTargetStopIntent(target, tc.rollout, tc.fence, tc.member, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("invalid binding accepted: %v", err)
			}
		})
	}
	intent, err := BuildHashiCorpTargetStopIntent(target, strings.Repeat("b", 32), strings.Repeat("c", 64), "node-a", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	dir := newHashiCorpTargetStopIntentTestDir(t)
	if err := PublishHashiCorpTargetStopIntent(dir, intent); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpTargetStopIntent(HashiCorpTargetStopIntentPath(dir), target, strings.Repeat("d", 32), intent.FenceSHA256, intent.NodeID); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("wrong rollout accepted: %v", err)
	}
	if _, err := InspectHashiCorpTargetStopIntent(HashiCorpTargetStopIntentPath(dir), target, intent.RolloutMigrationID, strings.Repeat("d", 64), intent.NodeID); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("wrong fence accepted: %v", err)
	}
	invalid := target
	invalid.ClusterID = string([]byte{0xff})
	invalid.TargetDigest, err = hashicorpTargetDigest(invalid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildHashiCorpTargetStopIntent(invalid, intent.RolloutMigrationID, intent.FenceSHA256, intent.NodeID, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("invalid UTF-8 identity accepted: %v", err)
	}
}

func TestHashiCorpTargetStopIntentStrictFileAndSymlinkGuards(t *testing.T) {
	target := hashicorpTargetStopIntentTestTarget(t)
	intent, err := BuildHashiCorpTargetStopIntent(target, strings.Repeat("b", 32), strings.Repeat("c", 64), "node-a", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	dir := newHashiCorpTargetStopIntentTestDir(t)
	path := HashiCorpTargetStopIntentPath(dir)
	raw, err := MarshalHashiCorpTargetStopIntent(intent)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		raw  []byte
	}{
		{"duplicate", []byte(`{"format":"compactfs-hashicorp-target-stop-intent","format":"compactfs-hashicorp-target-stop-intent"}`)},
		{"unknown", append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":true}`)...)},
		{"trailing", append(append([]byte(nil), raw...), []byte(" {}")...)},
		{"noncanonical", append([]byte(" "), raw...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.raw, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadHashiCorpTargetStopIntent(path); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("malformed marker err=%v", err)
			}
		})
	}
	badTimestamp := intent
	badTimestamp.RequestedAt = strings.TrimSuffix(intent.RequestedAt, "Z") + "+00:00"
	badTimestampRaw, err := json.Marshal(badTimestamp)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, badTimestampRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetStopIntent(path); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("non-UTC timestamp accepted: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	alias, err := os.MkdirTemp(filepath.Dir(dir), "target-stop-intent-alias-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(alias) })
	outside := newHashiCorpTargetStopIntentTestDir(t)
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStopIntent(alias, intent); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked target root accepted: %v", err)
	}
	if err := os.RemoveAll(alias); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "redirected-marker"), path); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStopIntent(dir, intent); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("final marker symlink accepted: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(outside, "redirected-marker")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("final marker symlink target changed: %v", err)
	}
}

func TestHashiCorpTargetStopIntentConcurrentExactPublish(t *testing.T) {
	target := hashicorpTargetStopIntentTestTarget(t)
	intent, err := BuildHashiCorpTargetStopIntent(target, strings.Repeat("b", 32), strings.Repeat("c", 64), "node-a", time.Date(2026, 12, 6, 9, 15, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	dir := newHashiCorpTargetStopIntentTestDir(t)
	const publishers = 16
	start := make(chan struct{})
	errs := make(chan error, publishers)
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- PublishHashiCorpTargetStopIntent(dir, intent)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent exact publish: %v", err)
		}
	}
	loaded, err := LoadHashiCorpTargetStopIntent(HashiCorpTargetStopIntentPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if loaded != intent {
		t.Fatalf("concurrent publish changed marker: got=%+v want=%+v", loaded, intent)
	}
}

func BenchmarkHashiCorpTargetStopIntentDigestPath(b *testing.B) {
	target := hashicorpTargetStopIntentTestTarget(b)
	intent, err := BuildHashiCorpTargetStopIntent(target, strings.Repeat("b", 32), strings.Repeat("c", 64), "node-a", time.Date(2026, 12, 6, 9, 20, 0, 0, time.UTC))
	if err != nil {
		b.Fatal(err)
	}
	dir, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-stop-intent-bench-")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := PublishHashiCorpTargetStopIntent(dir, intent); err != nil {
		b.Fatal(err)
	}
	path := HashiCorpTargetStopIntentPath(dir)
	b.Run("legacy_load_then_marshal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			loaded, err := LoadHashiCorpTargetStopIntent(path)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := HashiCorpTargetStopIntentSHA256(loaded); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("single_canonical_load_and_hash", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, _, err := loadHashiCorpTargetStopIntentWithDigest(path); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func mustMarshalJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
