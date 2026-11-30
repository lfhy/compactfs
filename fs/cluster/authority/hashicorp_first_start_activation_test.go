package authority

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHashiCorpFirstStartActivationHoldReleaseNoReplace(t *testing.T) {
	f := newConversionReceiptFixture(t)
	directory := t.TempDir()
	rolloutID := strings.Repeat("a", migrationIdentityLength)
	hold, err := BuildHashiCorpFirstStartActivationHold(rolloutID, f.authority, f.target,
		strings.Repeat("b", 64), strings.Repeat("c", 64), time.Date(2026, 11, 30, 2, 3, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatalf("exact hold retry: %v", err)
	}
	held, err := HashiCorpFirstStartActivationHeld(directory)
	if err != nil || !held {
		t.Fatalf("held=%t err=%v, want held", held, err)
	}
	releasedAt := time.Date(2026, 11, 30, 2, 4, 5, 0, time.UTC)
	if err := PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("d", 64), releasedAt); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("d", 64), releasedAt); err != nil {
		t.Fatalf("exact release retry: %v", err)
	}
	released, err := HashiCorpFirstStartActivationReleased(directory)
	if err != nil || !released {
		t.Fatalf("released=%t err=%v, want released", released, err)
	}
	held, err = HashiCorpFirstStartActivationHeld(directory)
	if err != nil || held {
		t.Fatalf("held=%t err=%v after release", held, err)
	}
	if err := os.WriteFile(filepath.Join(directory, hashicorpFirstStartActivationReleaseFile), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := HashiCorpFirstStartActivationReleased(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered release accepted: %v", err)
	}
}

func TestHashiCorpFirstStartActivationReleaseRequiresHold(t *testing.T) {
	directory := t.TempDir()
	if _, err := HashiCorpFirstStartActivationReleased(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing hold accepted: %v", err)
	}
}
