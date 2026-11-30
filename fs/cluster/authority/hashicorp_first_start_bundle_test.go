package authority

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func firstStartSidecars(t *testing.T, f conversionReceiptFixture, seed HashiCorpAuthoritySeedInventory) map[string]HashiCorpFirstStartRestore {
	t.Helper()
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(f.target.Members))
	for _, member := range f.target.Members {
		sidecar, err := BuildHashiCorpFirstStartRestore(f.authority, f.target, f.receipt, seed, member.NodeID, time.Date(2026, 11, 30, 1, 3, 0, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		sidecars[member.NodeID] = sidecar
	}
	return sidecars
}

func TestHashiCorpFirstStartRestoreBundleCompleteNoReplace(t *testing.T) {
	f := newConversionReceiptFixture(t)
	seed := firstStartSeedInventory(f.target)
	sidecars := firstStartSidecars(t, f, seed)
	bundle, err := BuildHashiCorpFirstStartRestoreBundle(f.authority, f.target, f.receipt, seed, sidecars, time.Date(2026, 11, 30, 1, 4, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpFirstStartRestoreBundle(bundle, f.authority, f.target, f.receipt, seed, sidecars); err != nil {
		t.Fatal(err)
	}
	path := HashiCorpFirstStartRestoreBundlePath(t.TempDir())
	if err := PublishHashiCorpFirstStartRestoreBundle(path, bundle); err != nil {
		t.Fatal(err)
	}
	directories := make(map[string]string, len(sidecars))
	for nodeID, sidecar := range sidecars {
		directory := t.TempDir()
		directories[nodeID] = directory
		if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(directory), sidecar); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := LoadAndValidateHashiCorpFirstStartRestoreBundle(path, f.authority, f.target, f.receipt, seed, directories); err != nil {
		t.Fatalf("disk bundle preflight failed: %v", err)
	}
	loaded, err := LoadHashiCorpFirstStartRestoreBundle(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(loaded, bundle) || !bytes.Equal(raw, mustRead(t, path)) {
		t.Fatalf("bundle round trip mismatch: loaded=%+v want=%+v", loaded, bundle)
	}
	if err := PublishHashiCorpFirstStartRestoreBundle(path, bundle); err != nil {
		t.Fatalf("exact retry failed: %v", err)
	}
	firstDir := directories[f.target.Members[0].NodeID]
	if err := os.WriteFile(HashiCorpFirstStartRestorePath(firstDir), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAndValidateHashiCorpFirstStartRestoreBundle(path, f.authority, f.target, f.receipt, seed, directories); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered disk sidecar accepted: %v", err)
	}
	for name, bad := range map[string][]byte{
		"trailing whitespace": append(append([]byte(nil), raw...), '\n'),
		"unknown field":       append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":1}`)...),
	} {
		t.Run(name, func(t *testing.T) {
			badPath := filepath.Join(t.TempDir(), "bundle.json")
			if err := os.WriteFile(badPath, bad, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadHashiCorpFirstStartRestoreBundle(badPath); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("malformed bundle accepted: %v", err)
			}
		})
	}
	changed := bundle
	changed.TargetDigest = strings.Repeat("e", 64)
	if err := PublishHashiCorpFirstStartRestoreBundle(path, changed); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed bundle accepted: %v", err)
	}
}

func TestHashiCorpFirstStartRestoreBundleRejectsIncompleteOrDriftedSet(t *testing.T) {
	f := newConversionReceiptFixture(t)
	seed := firstStartSeedInventory(f.target)
	sidecars := firstStartSidecars(t, f, seed)
	missing := make(map[string]HashiCorpFirstStartRestore, len(sidecars)-1)
	for nodeID, sidecar := range sidecars {
		if nodeID != f.target.Members[0].NodeID {
			missing[nodeID] = sidecar
		}
	}
	if _, err := BuildHashiCorpFirstStartRestoreBundle(f.authority, f.target, f.receipt, seed, missing, time.Now()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("incomplete sidecar set accepted: %v", err)
	}
	bundle, err := BuildHashiCorpFirstStartRestoreBundle(f.authority, f.target, f.receipt, seed, sidecars, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	drifted := make(map[string]HashiCorpFirstStartRestore, len(sidecars))
	for nodeID, sidecar := range sidecars {
		drifted[nodeID] = sidecar
	}
	drifted[f.target.Members[0].NodeID] = func() HashiCorpFirstStartRestore {
		changed := drifted[f.target.Members[0].NodeID]
		changed.SeedStateSHA256 = strings.Repeat("e", 64)
		return changed
	}()
	if err := ValidateHashiCorpFirstStartRestoreBundle(bundle, f.authority, f.target, f.receipt, seed, drifted); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("drifted sidecar set accepted: %v", err)
	}
}
