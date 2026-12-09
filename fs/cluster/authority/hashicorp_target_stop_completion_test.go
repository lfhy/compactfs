package authority

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func newHashiCorpTargetStopCompletionTestDir(t *testing.T) string {
	t.Helper()
	root := "/srv/compactfs-xfs/disk4"
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(root, "compactfs-target-stop-completion-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestHashiCorpTargetStopCompletionRoundTripAndFork(t *testing.T) {
	intentSHA := strings.Repeat("a", 64)
	inventorySHA := strings.Repeat("b", 64)
	finished := time.Date(2026, 12, 6, 10, 11, 12, 0, time.UTC)
	marker, err := BuildHashiCorpTargetStopCompletion(intentSHA, "node-a", -1, finished, inventorySHA, "supervisor-a")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := MarshalHashiCorpTargetStopCompletion(marker)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, mustMarshalJSON(t, marker)) {
		t.Fatalf("marker is not canonical: %s", raw)
	}
	digest, err := HashiCorpTargetStopCompletionSHA256(marker)
	if err != nil || len(digest) != 64 {
		t.Fatalf("completion digest=%q err=%v", digest, err)
	}
	dir := newHashiCorpTargetStopCompletionTestDir(t)
	if err := PublishHashiCorpTargetStopCompletion(dir, marker); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetStopCompletion(HashiCorpTargetStopCompletionPath(dir))
	if err != nil || loaded != marker {
		t.Fatalf("loaded=%+v err=%v want=%+v", loaded, err, marker)
	}
	inspected, err := InspectHashiCorpTargetStopCompletion(HashiCorpTargetStopCompletionPath(dir), intentSHA, "node-a", "supervisor-a", inventorySHA)
	if err != nil || inspected != marker {
		t.Fatalf("inspect=%+v err=%v want=%+v", inspected, err, marker)
	}
	if err := PublishHashiCorpTargetStopCompletion(dir, marker); err != nil {
		t.Fatalf("exact retry: %v", err)
	}
	fork := marker
	fork.SupervisorID = "supervisor-b"
	if err := PublishHashiCorpTargetStopCompletion(dir, fork); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed completion err=%v, want ErrMigrationFork", err)
	}
	if _, err := InspectHashiCorpTargetStopCompletion(HashiCorpTargetStopCompletionPath(dir), strings.Repeat("c", 64), marker.MemberID, marker.SupervisorID, marker.TargetStateInventorySHA256); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("wrong intent accepted: %v", err)
	}
}

func TestHashiCorpTargetStopCompletionFromAcceptedRetainsExitObservation(t *testing.T) {
	request, err := NewHashiCorpTargetStopRequest("/srv/compactfs-xfs/disk4/target-stop-completion/intent.json", strings.Repeat("a", 64), "node-a", "supervisor-a")
	if err != nil {
		t.Fatal(err)
	}
	accepted := HashiCorpTargetStopAccepted{
		Format: hashicorpTargetStopAcceptedFormat, FormatVersion: hashicorpTargetStopAcceptedVersion,
		Phase: hashicorpTargetStopAcceptedPhase, IntentPath: request.IntentPath, IntentSHA256: request.IntentSHA256,
		MemberID: request.MemberID, CallerID: request.CallerID, AcceptedAt: time.Date(2026, 12, 6, 10, 5, 0, 0, time.UTC).Format(time.RFC3339),
	}
	marker, err := BuildHashiCorpTargetStopCompletionFromAccepted(request, accepted, 17, time.Date(2026, 12, 6, 10, 6, 0, 0, time.UTC), "")
	if err != nil {
		t.Fatal(err)
	}
	if marker.ExitStatus != 17 || marker.IntentPath != request.IntentPath || marker.AcceptedAt != accepted.AcceptedAt || marker.SupervisorID != request.CallerID {
		t.Fatalf("marker=%+v", marker)
	}
	dir := newHashiCorpTargetStopCompletionTestDir(t)
	if err := PublishHashiCorpTargetStopCompletion(dir, marker); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetStopCompletion(HashiCorpTargetStopCompletionPath(dir))
	if err != nil || loaded != marker {
		t.Fatalf("loaded=%+v err=%v want=%+v", loaded, err, marker)
	}
}

func TestHashiCorpTargetStopCompletionV2RequiresStableProjection(t *testing.T) {
	intentSHA := strings.Repeat("a", 64)
	inventorySHA := strings.Repeat("b", 64)
	stableSHA := strings.Repeat("c", 64)
	finished := time.Date(2026, 12, 6, 10, 11, 12, 0, time.UTC)
	marker, err := BuildHashiCorpTargetStopCompletionWithStableProjection(intentSHA, "node-a", 0, finished, inventorySHA, stableSHA, "supervisor-a")
	if err != nil {
		t.Fatal(err)
	}
	if marker.FormatVersion != hashicorpTargetStopCompletionVersion || marker.TargetStateStableSHA256 != stableSHA {
		t.Fatalf("v2 marker=%+v", marker)
	}
	dir := newHashiCorpTargetStopCompletionTestDir(t)
	if err := PublishHashiCorpTargetStopCompletion(dir, marker); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetStopCompletion(HashiCorpTargetStopCompletionPath(dir))
	if err != nil || loaded != marker {
		t.Fatalf("loaded=%+v err=%v want=%+v", loaded, err, marker)
	}
	if _, err := BuildHashiCorpTargetStopCompletionWithStableProjection(intentSHA, "node-a", 0, finished, inventorySHA, "", "supervisor-a"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("v2 without stable projection accepted: %v", err)
	}
	if _, err := BuildHashiCorpTargetStopCompletionWithStableProjection(intentSHA, "node-a", 0, finished, inventorySHA, strings.Repeat("C", 64), "supervisor-a"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("v2 with uppercase stable projection accepted: %v", err)
	}
	legacy, err := BuildHashiCorpTargetStopCompletion(intentSHA, "node-a", 0, finished, inventorySHA, "supervisor-a")
	if err != nil {
		t.Fatal(err)
	}
	if legacy.FormatVersion != hashicorpTargetStopCompletionVersionV1 || legacy.TargetStateStableSHA256 != "" {
		t.Fatalf("legacy builder produced=%+v", legacy)
	}
	legacy.TargetStateStableSHA256 = stableSHA
	if _, err := MarshalHashiCorpTargetStopCompletion(legacy); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("v1 marker with stable projection accepted: %v", err)
	}
}

func TestHashiCorpTargetStopCompletionRejectsMalformedAndInvalidValues(t *testing.T) {
	base, err := BuildHashiCorpTargetStopCompletion(strings.Repeat("a", 64), "node-a", 0, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC), "", "supervisor-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildHashiCorpTargetStopCompletion(strings.Repeat("a", 64), "node-a", -2, time.Now().UTC(), "", "supervisor-a"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("invalid negative exit status accepted: %v", err)
	}
	if _, err := BuildHashiCorpTargetStopCompletion(strings.Repeat("a", 64), "node-a", 0, time.Now().UTC(), "ABC"+strings.Repeat("a", 61), "supervisor-a"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("uppercase inventory digest accepted: %v", err)
	}
	if _, err := BuildHashiCorpTargetStopCompletion(strings.Repeat("a", 64), "node-a", 0, time.Now().UTC(), string([]byte{0xff}), "supervisor-a"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("malformed inventory digest accepted: %v", err)
	}
	if _, err := BuildHashiCorpTargetStopCompletion(strings.Repeat("a", 64), string([]byte{0xff}), 0, time.Now().UTC(), "", "supervisor-a"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("malformed member identity accepted: %v", err)
	}
	if _, err := BuildHashiCorpTargetStopCompletion(strings.Repeat("a", 64), "node-a", 0, time.Now().UTC(), "", string([]byte{0xff})); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("malformed supervisor identity accepted: %v", err)
	}
	dir := newHashiCorpTargetStopCompletionTestDir(t)
	path := HashiCorpTargetStopCompletionPath(dir)
	raw, err := MarshalHashiCorpTargetStopCompletion(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "unknown", raw: append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":true}`)...)},
		{name: "trailing", raw: append(append([]byte(nil), raw...), []byte(" {}")...)},
		{name: "noncanonical", raw: append([]byte(" "), raw...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.raw, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadHashiCorpTargetStopCompletion(path); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("malformed marker err=%v", err)
			}
		})
	}
	duplicate := []byte(`{"format":"compactfs-hashicorp-target-stop-completion","format":"compactfs-hashicorp-target-stop-completion"}`)
	if err := os.WriteFile(path, duplicate, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetStopCompletion(path); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("duplicate marker fields accepted: %v", err)
	}
	alias, err := os.MkdirTemp(filepath.Dir(dir), "target-stop-completion-alias-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(alias) })
	if err := PublishHashiCorpTargetStopCompletion(alias, base); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked target root accepted: %v", err)
	}
}

func TestHashiCorpTargetStopCompletionConcurrentExactPublish(t *testing.T) {
	marker, err := BuildHashiCorpTargetStopCompletion(strings.Repeat("a", 64), "node-a", 0, time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC), strings.Repeat("b", 64), "supervisor-a")
	if err != nil {
		t.Fatal(err)
	}
	dir := newHashiCorpTargetStopCompletionTestDir(t)
	const publishers = 16
	start := make(chan struct{})
	errs := make(chan error, publishers)
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- PublishHashiCorpTargetStopCompletion(dir, marker)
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
	loaded, err := LoadHashiCorpTargetStopCompletion(HashiCorpTargetStopCompletionPath(dir))
	if err != nil || loaded != marker {
		t.Fatalf("concurrent publish loaded=%+v err=%v", loaded, err)
	}
}
