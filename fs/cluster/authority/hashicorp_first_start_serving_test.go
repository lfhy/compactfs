package authority

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// This fixture uses existing canonical conversion/seed records. Its completion
// marker and external proof-set digest are explicit operator test fixtures,
// not evidence of a live product transition or weighted/WAL/native conversion.
func firstStartServingFixture(t *testing.T, service string) (conversionReceiptFixture, HashiCorpFirstStartActivationHold, map[string]string) {
	t.Helper()
	f := newConversionReceiptFixture(t)
	seed := firstStartSeedInventory(f.target)
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(f.target, seed)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 3, 10, 11, 12, 0, time.UTC)
	hold, err := BuildHashiCorpFirstStartActivationHoldWithServing(strings.Repeat("a", migrationIdentityLength), f.authority, f.target, strings.Repeat("b", 64), seedSHA, now, service)
	if err != nil {
		t.Fatal(err)
	}
	roots := make(map[string]string)
	for _, member := range f.target.Members {
		dir := t.TempDir()
		roots[member.NodeID] = dir
		if err := publishAuthorityMigration(dir, f.authority, nil); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(dir), f.target); err != nil {
			t.Fatal(err)
		}
		sidecar, err := BuildHashiCorpFirstStartRestore(f.authority, f.target, f.receipt, seed, member.NodeID, now)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(dir), sidecar); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartActivationHold(dir, hold); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartServingHold(dir, member.NodeID, service); err != nil {
			t.Fatal(err)
		}
	}
	return f, hold, roots
}

func TestFirstStartServingLegacyCanonicalAndCompatibility(t *testing.T) {
	f, hold, _, dir := firstStartActivationFixture(t)
	raw, err := MarshalHashiCorpFirstStartActivationHold(hold)
	if err != nil {
		t.Fatal(err)
	}
	// Freeze the original v1 field set/order/omitempty contract independently
	// of the newly extended struct so old digests do not silently change.
	old := struct {
		Format               string `json:"format"`
		FormatVersion        uint32 `json:"format_version"`
		RolloutMigrationID   string `json:"rollout_migration_id"`
		AuthorityMigrationID string `json:"authority_migration_id"`
		TargetMigrationID    string `json:"target_migration_id"`
		TargetDigest         string `json:"target_digest"`
		BundleSHA256         string `json:"bundle_sha256"`
		SeedInventorySHA256  string `json:"seed_inventory_sha256"`
		CreatedAt            string `json:"created_at"`
	}{hold.Format, 1, hold.RolloutMigrationID, hold.AuthorityMigrationID, hold.TargetMigrationID, hold.TargetDigest, hold.BundleSHA256, hold.SeedInventorySHA256, hold.CreatedAt}
	if !bytes.Equal(raw, mustJSON(t, old)) {
		t.Fatal("legacy canonical hold bytes changed")
	}
	for _, change := range []string{"require", "service", "protocol"} {
		bad := hold
		switch change {
		case "require":
			bad.RequireServing = true
		case "service":
			bad.AuthorityService = "meta"
		case "protocol":
			bad.ServingProtocolVersion = 1
		}
		if _, err := MarshalHashiCorpFirstStartActivationHold(bad); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("v1 accepted new field %s: %v", change, err)
		}
	}
	if _, err := BuildHashiCorpFirstStartActivationHoldWithServing(hold.RolloutMigrationID, f.authority, f.target, hold.BundleSHA256, hold.SeedInventorySHA256, time.Now(), "unknown"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatal(err)
	}
	gate, err := NewHashiCorpFirstStartServingGate(dir, f.target.Members[0].NodeID, "meta")
	if err != nil {
		t.Fatal(err)
	}
	// Legacy mode is deliberately cached: no request filesystem reads even
	// when this test removes its old anchor after construction.
	if err := os.Remove(HashiCorpFirstStartActivationHoldPath(dir)); err != nil {
		t.Fatal(err)
	}
	if err := gate.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	plain := t.TempDir()
	gate, err = NewHashiCorpFirstStartServingGate(plain, "normal-node", "auth")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(plain, plain+"-moved"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Rename(plain+"-moved", plain) })
	if err := gate.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestFirstStartServingHeldAcrossActivationCompletionAndReopen(t *testing.T) {
	f, hold, roots := firstStartServingFixture(t, "meta")
	member := f.target.Members[0].NodeID
	dir := roots[member]
	gate, err := NewHashiCorpFirstStartServingGate(dir, member, "meta")
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Check(context.Background()); !errors.Is(err, ErrFirstStartServingHeld) {
		t.Fatal(err)
	}
	if err := validateHashiCorpFirstStartServingRuntime(dir, member); err != nil {
		t.Fatal(err)
	}
	for _, root := range roots {
		if err := PublishHashiCorpFirstStartActivationRelease(root, hold, strings.Repeat("d", 64), time.Date(2026, 12, 3, 10, 12, 0, 0, time.UTC)); err != nil {
			t.Fatal(err)
		}
	}
	if err := PublishHashiCorpFirstStartActivationComplete(dir, 9, time.Date(2026, 12, 3, 10, 13, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	for _, root := range roots {
		nodeID := member
		for key, value := range roots {
			if value == root {
				nodeID = key
			}
		}
		reopened, err := NewHashiCorpFirstStartServingGate(root, nodeID, "meta")
		if err != nil {
			t.Fatal(err)
		}
		if err := reopened.Check(context.Background()); !errors.Is(err, ErrFirstStartServingHeld) {
			t.Fatalf("completion opened product gate: %v", err)
		}
	}
	if err := gate.Check(context.Background()); !errors.Is(err, ErrFirstStartServingHeld) {
		t.Fatal(err)
	}
	proofFixture := strings.Repeat("e", 64)
	for nodeID, root := range roots {
		if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, nodeID, "meta", dir, proofFixture, time.Date(2026, 12, 3, 10, 14, 0, 0, time.UTC)); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, nodeID, "meta", dir, proofFixture, time.Date(2026, 12, 3, 10, 14, 0, 0, time.UTC)); err != nil {
			t.Fatalf("exact retry failed: %v", err)
		}
		fresh, err := NewHashiCorpFirstStartServingGate(root, nodeID, "meta")
		if err != nil {
			t.Fatal(err)
		}
		if err := fresh.Check(context.Background()); err != nil {
			t.Fatal(err)
		}
		if nodeID != member {
			if _, err := os.Lstat(HashiCorpFirstStartActivationCompletePath(root)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("follower local completion was manufactured: %v", err)
			}
		}
	}
	if err := gate.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := gate.Check(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := gate.Check(nil); err == nil {
		t.Fatal("nil context accepted")
	}
	if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(dir, member, "meta", dir, strings.Repeat("f", 64), time.Date(2026, 12, 3, 10, 14, 0, 0, time.UTC)); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("authorization replacement accepted: %v", err)
	}
}

func TestFirstStartServingRejectsMissingDriftForeignAndMixedEvidence(t *testing.T) {
	for _, kind := range []string{"missing-leaf", "missing-anchor", "changed-anchor", "foreign-node", "wrong-service", "sidecar-node", "sidecar-receipt", "mixed-legacy"} {
		t.Run(kind, func(t *testing.T) {
			f, hold, roots := firstStartServingFixture(t, "auth")
			node := f.target.Members[0].NodeID
			dir := roots[node]
			gate, err := NewHashiCorpFirstStartServingGate(dir, node, "auth")
			if err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "missing-leaf":
				if err := os.Remove(HashiCorpFirstStartServingHoldPath(dir)); err != nil {
					t.Fatal(err)
				}
			case "missing-anchor":
				if err := os.Remove(HashiCorpFirstStartActivationHoldPath(dir)); err != nil {
					t.Fatal(err)
				}
			case "changed-anchor":
				hold.BundleSHA256 = strings.Repeat("c", 64)
				if err := os.WriteFile(HashiCorpFirstStartActivationHoldPath(dir), mustJSON(t, hold), 0600); err != nil {
					t.Fatal(err)
				}
			case "foreign-node":
				node = "foreign-node"
			case "wrong-service":
				if _, err := NewHashiCorpFirstStartServingGate(dir, node, "meta"); !errors.Is(err, ErrMigrationMismatch) {
					t.Fatal(err)
				}
				return
			case "sidecar-node":
				sidecar, err := LoadHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(dir))
				if err != nil {
					t.Fatal(err)
				}
				sidecar.NodeID = f.target.Members[1].NodeID
				if err := os.WriteFile(HashiCorpFirstStartRestorePath(dir), mustJSON(t, sidecar), 0600); err != nil {
					t.Fatal(err)
				}
			case "sidecar-receipt":
				sidecar, err := LoadHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(dir))
				if err != nil {
					t.Fatal(err)
				}
				sidecar.ReceiptSHA256 = strings.Repeat("f", 64)
				if err := os.WriteFile(HashiCorpFirstStartRestorePath(dir), mustJSON(t, sidecar), 0600); err != nil {
					t.Fatal(err)
				}
			case "mixed-legacy":
				hold.FormatVersion = 1
				hold.RequireServing = false
				hold.AuthorityService = ""
				hold.ServingProtocolVersion = 0
				if err := os.WriteFile(HashiCorpFirstStartActivationHoldPath(dir), mustJSON(t, hold), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := NewHashiCorpFirstStartServingGate(dir, node, "auth"); err == nil {
				t.Fatal("constructor accepted missing/drifted serving requirement")
			}
			if kind != "foreign-node" {
				if err := gate.Check(context.Background()); err == nil || errors.Is(err, ErrFirstStartServingHeld) {
					t.Fatalf("required gate silently fell back: %v", err)
				}
			}
			if err := validateHashiCorpFirstStartServingRuntime(dir, node); err == nil {
				t.Fatal("runtime startup accepted missing/drifted v2 leaf")
			}
		})
	}
}

func TestFirstStartServingCanonicalSchemaBoundsAndSymlinks(t *testing.T) {
	f, hold, roots := firstStartServingFixture(t, "meta")
	node := f.target.Members[0].NodeID
	dir := roots[node]
	leaf, err := LoadHashiCorpFirstStartServingHold(HashiCorpFirstStartServingHoldPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	original := mustJSON(t, leaf)
	for _, raw := range [][]byte{append(bytes.Clone(original), '\n'), append([]byte(`{"format_version":1,`), original[1:]...), bytes.Replace(original, []byte(`"format_version":1`), []byte(`"format_version":null`), 1), append(original, []byte(`{}`)...), []byte(strings.Repeat("x", int(maxHashicorpFirstStartActivationBytes)+1))} {
		if err := os.WriteFile(HashiCorpFirstStartServingHoldPath(dir), raw, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadHashiCorpFirstStartServingHold(HashiCorpFirstStartServingHoldPath(dir)); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(HashiCorpFirstStartServingHoldPath(dir), original, 0600); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartServingHold(dir, node, "meta"); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartServingHold(dir, f.target.Members[1].NodeID, "meta"); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatal(err)
	}
	outside := t.TempDir()
	link := filepath.Join(t.TempDir(), "redirect")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpFirstStartServingHold(HashiCorpFirstStartServingHoldPath(link)); err == nil {
		t.Fatal("symlinked ancestor accepted")
	}
	if err := os.Remove(HashiCorpFirstStartServingHoldPath(dir)); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "never-written"), HashiCorpFirstStartServingHoldPath(dir)); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartServingHold(dir, node, "meta"); err == nil {
		t.Fatal("final symlink publication accepted")
	}
	if _, err := os.Lstat(filepath.Join(outside, "never-written")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("redirect target was written")
	}
	// All newly required v2 fields are mandatory and their version is explicit.
	for _, change := range []string{"require", "service", "protocol", "version"} {
		bad := hold
		switch change {
		case "require":
			bad.RequireServing = false
		case "service":
			bad.AuthorityService = ""
		case "protocol":
			bad.ServingProtocolVersion = 0
		case "version":
			bad.FormatVersion = 3
		}
		if _, err := MarshalHashiCorpFirstStartActivationHold(bad); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatal(err)
		}
	}
}

func TestFirstStartServingAuthorizationRequiresExplicitProofAndMatchingCompletion(t *testing.T) {
	f, hold, roots := firstStartServingFixture(t, "meta")
	node := f.target.Members[0].NodeID
	dir := roots[node]
	stamp := time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC)
	proofFixture := strings.Repeat("e", 64)
	if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(dir, node, "meta", dir, proofFixture, stamp); err == nil {
		t.Fatal("no activation release/completion accepted")
	}
	if err := PublishHashiCorpFirstStartActivationRelease(dir, hold, strings.Repeat("d", 64), stamp); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(dir, node, "meta", dir, proofFixture, stamp); err == nil {
		t.Fatal("released but incomplete target authorized")
	}
	if err := PublishHashiCorpFirstStartActivationComplete(dir, 9, stamp); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(dir, node, "meta", dir, "", stamp); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatal(err)
	}
	if _, err := os.Lstat(HashiCorpFirstStartServingAuthorizationPath(dir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed authorization published bytes")
	}
	if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(dir, node, "meta", dir, proofFixture, stamp); err != nil {
		t.Fatal(err)
	}
	gate, err := NewHashiCorpFirstStartServingGate(dir, node, "meta")
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	auth, err := LoadHashiCorpFirstStartServingAuthorization(HashiCorpFirstStartServingAuthorizationPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"proof-drift", "completion-member", "release", "scope"} {
		changed := auth
		switch field {
		case "proof-drift":
			changed.TransitionProofSetSHA256 = strings.Repeat("f", 64)
		case "completion-member":
			changed.CompletionNodeID = "foreign"
		case "release":
			changed.ActivationReleaseSHA256 = strings.Repeat("f", 64)
		case "scope":
			changed.AuthorityService = "auth"
		}
		if err := os.WriteFile(HashiCorpFirstStartServingAuthorizationPath(dir), mustJSON(t, changed), 0600); err != nil {
			t.Fatal(err)
		}
		if err := gate.Check(context.Background()); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("authorization %s accepted: %v", field, err)
		}
	}
	if err := os.Remove(HashiCorpFirstStartServingAuthorizationPath(dir)); err != nil {
		t.Fatal(err)
	}
	if err := gate.Check(context.Background()); !errors.Is(err, ErrFirstStartServingHeld) {
		t.Fatal(err)
	}
}
