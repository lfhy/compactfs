package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func hashicorpTargetStopAcceptedMarkerTestValue(t *testing.T, dir string) HashiCorpTargetStopAcceptedMarker {
	t.Helper()
	accepted := HashiCorpTargetStopAccepted{
		Format: hashicorpTargetStopAcceptedFormat, FormatVersion: hashicorpTargetStopAcceptedVersion,
		Phase: hashicorpTargetStopAcceptedPhase, IntentPath: HashiCorpTargetStopIntentPath(dir),
		IntentSHA256: strings.Repeat("c", 64), MemberID: "node-a", CallerID: "operator-a",
		AcceptedAt: time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC).Format(time.RFC3339),
	}
	marker, err := BuildHashiCorpTargetStopAcceptedMarker(accepted)
	if err != nil {
		t.Fatal(err)
	}
	return marker
}

func TestHashiCorpTargetStopAcceptedMarkerRoundTripAndFork(t *testing.T) {
	dir := newHashiCorpTargetStopIntentTestDir(t)
	marker := hashicorpTargetStopAcceptedMarkerTestValue(t, dir)
	raw, err := MarshalHashiCorpTargetStopAcceptedMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, mustMarshalJSON(t, marker)) {
		t.Fatalf("marker is not canonical: %s", raw)
	}
	digest, err := HashiCorpTargetStopAcceptedMarkerSHA256(marker)
	if err != nil || len(digest) != 64 {
		t.Fatalf("marker digest=%q err=%v", digest, err)
	}
	if err := PublishHashiCorpTargetStopAcceptedMarker(dir, marker); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStopAcceptedMarker(dir, marker); err != nil {
		t.Fatalf("exact retry: %v", err)
	}
	loaded, err := LoadHashiCorpTargetStopAcceptedMarker(HashiCorpTargetStopAcceptedMarkerPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if loaded != marker {
		t.Fatalf("loaded marker=%+v want=%+v", loaded, marker)
	}
	loadedDigest, err := HashiCorpTargetStopAcceptedMarkerSHA256(loaded)
	if err != nil || loadedDigest != digest {
		t.Fatalf("loaded digest=%q err=%v want=%q", loadedDigest, err, digest)
	}
	fork := marker
	fork.CallerID = "operator-b"
	if err := PublishHashiCorpTargetStopAcceptedMarker(dir, fork); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("fork publish err=%v", err)
	}
	if got := loaded.Accepted(); got.IntentPath != marker.IntentPath || got.AcceptedAt != marker.AcceptedAt {
		t.Fatalf("wire acceptance lost binding: %+v", got)
	}
	otherDir := newHashiCorpTargetStopIntentTestDir(t)
	if err := PublishHashiCorpTargetStopAcceptedMarker(otherDir, marker); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("directory drift publish err=%v", err)
	}
}

func TestHashiCorpTargetStopAcceptedMarkerConcurrentExactPublish(t *testing.T) {
	dir := newHashiCorpTargetStopIntentTestDir(t)
	marker := hashicorpTargetStopAcceptedMarkerTestValue(t, dir)
	const publishers = 8
	errs := make(chan error, publishers)
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- PublishHashiCorpTargetStopAcceptedMarker(dir, marker)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent exact publish: %v", err)
		}
	}
	loaded, err := LoadHashiCorpTargetStopAcceptedMarker(HashiCorpTargetStopAcceptedMarkerPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if loaded != marker {
		t.Fatalf("concurrent winner=%+v want=%+v", loaded, marker)
	}
}

func TestHashiCorpTargetStopAcceptedMarkerRejectsUnsafeAndNoncanonicalFiles(t *testing.T) {
	dir := newHashiCorpTargetStopIntentTestDir(t)
	marker := hashicorpTargetStopAcceptedMarkerTestValue(t, dir)
	path := HashiCorpTargetStopAcceptedMarkerPath(dir)
	raw, err := MarshalHashiCorpTargetStopAcceptedMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "duplicate", raw: []byte(`{"format":"compactfs-hashicorp-target-stop-accepted-marker","format":"compactfs-hashicorp-target-stop-accepted-marker"}`)},
		{name: "unknown", raw: append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":true}`)...)},
		{name: "trailing", raw: append(append([]byte(nil), raw...), []byte(" {}")...)},
		{name: "noncanonical", raw: append([]byte(" "), raw...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.raw, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadHashiCorpTargetStopAcceptedMarker(path); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("malformed marker err=%v", err)
			}
		})
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(filepath.Dir(dir), "accepted-marker-alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(alias) })
	if err := PublishHashiCorpTargetStopAcceptedMarker(alias, marker); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked root publish err=%v", err)
	}
	if err := os.Symlink(filepath.Join(filepath.Dir(dir), "outside-accepted-marker"), path); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetStopAcceptedMarker(path); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked marker load err=%v", err)
	}
}

func TestHashiCorpTargetStopHandlerPersistsAcceptedBeforeCallbackAndRetriesSameACK(t *testing.T) {
	target := hashicorpTargetStopIntentTestTarget(t)
	dir := newHashiCorpTargetStopIntentTestDir(t)
	intent, err := BuildHashiCorpTargetStopIntent(target, strings.Repeat("b", 32), strings.Repeat("c", 64), "node-a", time.Date(2026, 12, 6, 10, 5, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStopIntent(dir, intent); err != nil {
		t.Fatal(err)
	}
	digest, err := HashiCorpTargetStopIntentSHA256(intent)
	if err != nil {
		t.Fatal(err)
	}
	request, err := NewHashiCorpTargetStopRequest(HashiCorpTargetStopIntentPath(dir), digest, "node-a", "operator-a")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	callbackCalls := 0
	reject := HashiCorpTargetStopHandlerWithCallback(HashiCorpTargetStopIntentPath(dir), "node-a", func(HashiCorpTargetStopRequest) error {
		callbackCalls++
		if _, err := LoadHashiCorpTargetStopAcceptedMarker(HashiCorpTargetStopAcceptedMarkerPath(dir)); err != nil {
			t.Fatalf("callback ran before durable acceptance marker: %v", err)
		}
		return errors.New("queue full")
	})
	if _, err := reject(context.Background(), cluster.Principal{ID: "operator-a", Roles: []string{"admin"}}, MethodHashiCorpTargetStop, raw); err == nil {
		t.Fatal("callback rejection unexpectedly accepted")
	} else {
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
			t.Fatalf("callback rejection err=%v", err)
		}
	}
	if callbackCalls != 1 {
		t.Fatalf("callback calls=%d want=1", callbackCalls)
	}
	first, err := LoadHashiCorpTargetStopAcceptedMarker(HashiCorpTargetStopAcceptedMarkerPath(dir))
	if err != nil {
		t.Fatalf("accepted marker missing after callback rejection: %v", err)
	}
	firstDigest, err := HashiCorpTargetStopAcceptedMarkerSHA256(first)
	if err != nil {
		t.Fatal(err)
	}
	acceptedHandler := HashiCorpTargetStopHandlerWithCallback(HashiCorpTargetStopIntentPath(dir), "node-a", func(HashiCorpTargetStopRequest) error { return nil })
	value, err := acceptedHandler(context.Background(), cluster.Principal{ID: "operator-a", Roles: []string{"admin"}}, MethodHashiCorpTargetStop, raw)
	if err != nil {
		t.Fatal(err)
	}
	accepted, ok := value.(HashiCorpTargetStopAccepted)
	if !ok {
		t.Fatalf("accepted value type=%T", value)
	}
	if accepted != first.Accepted() {
		t.Fatalf("accepted=%+v marker=%+v", accepted, first.Accepted())
	}
	second, err := LoadHashiCorpTargetStopAcceptedMarker(HashiCorpTargetStopAcceptedMarkerPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	secondDigest, err := HashiCorpTargetStopAcceptedMarkerSHA256(second)
	if err != nil || secondDigest != firstDigest {
		t.Fatalf("retry digest=%q err=%v first=%q", secondDigest, err, firstDigest)
	}
}
