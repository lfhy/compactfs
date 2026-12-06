package authority

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHashiCorpTargetStopStoppedMarkerRoundTripAndRunError(t *testing.T) {
	dir := newHashiCorpTargetStopIntentTestDir(t)
	accepted := hashicorpTargetStopAcceptedMarkerTestValue(t, dir)
	if err := PublishHashiCorpTargetStopAcceptedMarker(dir, accepted); err != nil {
		t.Fatal(err)
	}
	request, err := NewHashiCorpTargetStopRequest(accepted.IntentPath, accepted.IntentSHA256, accepted.MemberID, accepted.CallerID)
	if err != nil {
		t.Fatal(err)
	}
	marker, err := BuildHashiCorpTargetStopStoppedMarkerForRequest(dir, request, time.Date(2026, 12, 6, 10, 30, 0, 123000000, time.UTC), nil)
	if err != nil {
		t.Fatal(err)
	}
	if marker.RunStatus != "returned" || marker.ExitStatus != 0 || marker.RunError != "" {
		t.Fatalf("marker status=%+v", marker)
	}
	if err := PublishHashiCorpTargetStopStoppedMarker(dir, request, time.Date(2026, 12, 6, 10, 30, 0, 123000000, time.UTC), nil); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStopStoppedMarker(dir, request, time.Date(2026, 12, 6, 10, 30, 0, 123000000, time.UTC), nil); err != nil {
		t.Fatalf("exact retry: %v", err)
	}
	loaded, err := LoadHashiCorpTargetStopStoppedMarker(HashiCorpTargetStopStoppedMarkerPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if loaded != marker {
		t.Fatalf("loaded=%+v want=%+v", loaded, marker)
	}
	if _, err := BuildHashiCorpTargetStopStoppedMarkerForRequest(dir, request, time.Now().UTC(), errors.New("run failed")); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("run error marker err=%v", err)
	}
	forged := loaded
	forged.AcceptedMarkerSHA256 = strings.Repeat("d", 64)
	if _, err := MarshalHashiCorpTargetStopStoppedMarker(forged); err != nil {
		t.Fatalf("self-consistent forged marker should remain syntactically valid: %v", err)
	}
}

func TestHashiCorpTargetStopStoppedMarkerRejectsDirectoryDriftAndUnsafeFiles(t *testing.T) {
	dir := newHashiCorpTargetStopIntentTestDir(t)
	accepted := hashicorpTargetStopAcceptedMarkerTestValue(t, dir)
	if err := PublishHashiCorpTargetStopAcceptedMarker(dir, accepted); err != nil {
		t.Fatal(err)
	}
	request, err := NewHashiCorpTargetStopRequest(accepted.IntentPath, accepted.IntentSHA256, accepted.MemberID, accepted.CallerID)
	if err != nil {
		t.Fatal(err)
	}
	other := newHashiCorpTargetStopIntentTestDir(t)
	if err := PublishHashiCorpTargetStopStoppedMarker(other, request, time.Now().UTC(), nil); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("directory drift err=%v", err)
	}
	path := HashiCorpTargetStopStoppedMarkerPath(dir)
	if err := os.WriteFile(path, []byte(`{"format":"compactfs-hashicorp-target-stop-stopped-marker","format":"x"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetStopStoppedMarker(path); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("duplicate marker err=%v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(filepath.Dir(dir), "stopped-marker-alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(alias) })
	if err := PublishHashiCorpTargetStopStoppedMarker(alias, request, time.Now().UTC(), nil); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked directory err=%v", err)
	}
}
