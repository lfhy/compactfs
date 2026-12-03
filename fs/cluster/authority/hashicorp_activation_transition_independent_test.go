package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// These are local publication/failure fixtures, not product or migration
// qualification. FreshStaticSnapshot creates real initial Raft files; the
// completed bootstrap and opened Authority DB are explicit local fixtures.
// The actual Meta/Auth process tests separately exercise genuine completion.
type activationTransitionIndependentFixture struct {
	spec  HashiCorpFirstStartActivationTransitionSpec
	path  string
	nodes []string
	hold  HashiCorpFirstStartActivationHold
}

func newActivationTransitionIndependentFixture(t *testing.T, service string) activationTransitionIndependentFixture {
	t.Helper()
	c := newConversionReceiptFixture(t)
	root := t.TempDir()
	at := time.Date(2026, 12, 4, 20, 0, 0, 0, time.UTC)
	f := activationTransitionIndependentFixture{path: filepath.Join(root, "activation-intent.json")}
	f.spec = HashiCorpFirstStartActivationTransitionSpec{Authority: c.authority, Target: c.target,
		ReceiptPath: filepath.Join(root, "receipt.json"), SeedInventoryPath: filepath.Join(root, "seed.json"), RestoreBundlePath: filepath.Join(root, "bundle.json"), SourceImageDirectory: filepath.Join(root, "image"), InventoryPath: filepath.Join(root, "completed.json"),
		AuthorityDirectories: map[string]string{}, StateDirectories: map[string]string{}, AuthorityService: service, RolloutMigrationID: c.fence.MigrationID, ReleaseAt: at}
	if err := os.Mkdir(f.spec.SourceImageDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	payload, err := EncodeAuthoritySnapshotImage(c.image)
	if err != nil {
		t.Fatal(err)
	}
	imageAt, err := time.Parse(time.RFC3339, c.artifact.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PublishAuthoritySnapshotImageArtifact(f.spec.SourceImageDirectory, c.authority, payload, imageAt); err != nil {
		t.Fatal(err)
	}
	if err := PublishAuthorityConversionReceipt(f.spec.ReceiptPath, c.receipt); err != nil {
		t.Fatal(err)
	}
	members := make([]hashicorpraft.Member, 0, len(c.target.Members))
	for _, m := range c.target.Members {
		members = append(members, hashicorpraft.Member{ID: m.NodeID, Address: m.Address})
	}
	for _, m := range c.target.Members {
		r := filepath.Join(root, m.NodeID)
		s := filepath.Join(r, hashicorpStateDirName)
		if err := os.MkdirAll(s, 0700); err != nil {
			t.Fatal(err)
		}
		f.spec.AuthorityDirectories[m.NodeID], f.spec.StateDirectories[m.NodeID] = r, s
		f.nodes = append(f.nodes, m.NodeID)
		if _, err := hashicorpraft.PrepareFreshStaticSnapshot(hashicorpraft.FreshSnapshotSpec{Dir: s, Identity: hashicorpraft.IdentitySpec{ClusterID: c.target.ClusterID, NodeID: m.NodeID, PeerNodeID: m.PeerNodeID, Incarnation: m.Incarnation, Epoch: m.Epoch, GroupID: c.target.GroupID, Generation: c.target.Generation, Members: members}, Payload: payload, PayloadSHA256: AuthoritySnapshotImageSHA256(payload)}); err != nil {
			t.Fatal(err)
		}
		if err := publishAuthorityMigration(r, c.authority, nil); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(r), c.target); err != nil {
			t.Fatal(err)
		}
	}
	seed, err := inspectHashiCorpAuthoritySeed(c.target, f.spec.StateDirectories, at.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpAuthoritySeedInventory(f.spec.SeedInventoryPath, c.target, seed); err != nil {
		t.Fatal(err)
	}
	sidecars := map[string]HashiCorpFirstStartRestore{}
	for _, node := range f.nodes {
		sidecar, err := BuildHashiCorpFirstStartRestore(c.authority, c.target, c.receipt, seed, node, at.Add(-time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		sidecars[node] = sidecar
		if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(f.spec.AuthorityDirectories[node]), sidecar); err != nil {
			t.Fatal(err)
		}
	}
	bundle, err := BuildHashiCorpFirstStartRestoreBundle(c.authority, c.target, c.receipt, seed, sidecars, at.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartRestoreBundle(f.spec.RestoreBundlePath, bundle); err != nil {
		t.Fatal(err)
	}
	bundleRaw, err := MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(c.target, seed)
	if err != nil {
		t.Fatal(err)
	}
	f.hold, err = BuildHashiCorpFirstStartActivationHoldWithServingHistory(c.fence.MigrationID, c.authority, c.target, nativeVerificationSHA(bundleRaw), seedSHA, at, service)
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range f.nodes {
		r := f.spec.AuthorityDirectories[node]
		if err := PublishHashiCorpFirstStartActivationHold(r, f.hold); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartServingHold(r, node, service); err != nil {
			t.Fatal(err)
		}
		if err := writeEngineIdentity(r, engineIdentityFor(hashicorpConsensusEngine), nil); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(r, authorityDatabaseFileName), []byte("explicit-local-opened-authority-fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		bootstrap := filepath.Join(f.spec.StateDirectories[node], "bootstrap-state.json")
		var marker servingHistoryIndependentBootstrap
		if err := json.Unmarshal(mustRead(t, bootstrap), &marker); err != nil {
			t.Fatal(err)
		}
		marker.State = "complete"
		if err := os.WriteFile(bootstrap, mustJSON(t, marker), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func activationTransitionIndependentNoRelease(t *testing.T, f activationTransitionIndependentFixture) {
	t.Helper()
	for _, node := range f.nodes {
		r := f.spec.AuthorityDirectories[node]
		for _, path := range []string{HashiCorpFirstStartActivationReleasePath(r), HashiCorpFirstStartServingAuthorizationPath(r), HashiCorpFirstStartServingHistoryIntentPath(r)} {
			releasePlanIndependentAbsent(t, path)
		}
	}
}

func TestActivationTransitionIndependentFrozenInventory(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f := newActivationTransitionIndependentFixture(t, service)
			intent, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := MarshalHashiCorpFirstStartActivationTransitionIntent(intent)
			if err != nil || !bytes.Equal(raw, mustRead(t, f.path)) {
				t.Fatalf("canonical intent: %v", err)
			}
			activationTransitionIndependentNoRelease(t, f)
			releasePlanIndependentAbsent(t, f.spec.InventoryPath)
			// A changed live store must invalidate the historical full inventory,
			// but must never trigger a new inventory on an intent retry.
			node := f.nodes[0]
			store := filepath.Join(f.spec.StateDirectories[node], "raft.db")
			file, err := os.OpenFile(store, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := file.Write([]byte("local-later-store-fixture"))
			if err := errors.Join(writeErr, file.Close()); err != nil {
				t.Fatal(err)
			}
			retry, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec)
			if err != nil || !reflect.DeepEqual(retry, intent) || !bytes.Equal(raw, mustRead(t, f.path)) {
				t.Fatalf("intent refreshed or reinspected live store: %v", err)
			}
			if _, err := ResumeHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec.AuthorityDirectories, f.spec.StateDirectories); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(intent.Artifacts.CompletedInventory, mustRead(t, f.spec.InventoryPath)) {
				t.Fatal("resume changed the original inventory raw bytes")
			}
			for _, node := range f.nodes {
				r := f.spec.AuthorityDirectories[node]
				if !bytes.Equal(intent.Artifacts.ActivationRelease, mustRead(t, HashiCorpFirstStartActivationReleasePath(r))) {
					t.Fatal("resume changed the original release")
				}
				releasePlanIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(r))
			}
			// Explicit local later completion/grants exercise retry policy only;
			// real products separately exercise actual business/failover/cold.
			if err := PublishHashiCorpFirstStartActivationComplete(f.spec.AuthorityDirectories[f.nodes[0]], 9, f.spec.ReleaseAt.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			for _, node := range f.nodes {
				if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(f.spec.AuthorityDirectories[node], node, service, f.spec.AuthorityDirectories[f.nodes[0]], nativeVerificationSHA([]byte("explicit-local-proof-fixture")), f.spec.ReleaseAt.Add(2*time.Minute)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec); err != nil {
				t.Fatal(err)
			}
			if _, err := ResumeHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec.AuthorityDirectories, f.spec.StateDirectories); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(raw, mustRead(t, f.path)) {
				t.Fatal("later grant replaced fixed activation intent")
			}
		})
	}
}

func TestActivationTransitionIndependentCancellation(t *testing.T) {
	f := newActivationTransitionIndependentFixture(t, "meta")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, ctx := range []context.Context{nil, ctx} {
		if got, err := PrepareHashiCorpFirstStartActivationTransition(ctx, f.path, f.spec); err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionIntent{}) {
			t.Fatalf("canceled/nil context returned intent: %v", err)
		}
		releasePlanIndependentAbsent(t, f.path)
		activationTransitionIndependentNoRelease(t, f)
	}
	if _, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec); err != nil {
		t.Fatal(err)
	}
	for _, ctx := range []context.Context{nil, ctx} {
		if got, err := ResumeHashiCorpFirstStartActivationTransition(ctx, f.path, f.spec.AuthorityDirectories, f.spec.StateDirectories); err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionResult{}) {
			t.Fatalf("canceled/nil context returned release: %v", err)
		}
		activationTransitionIndependentNoRelease(t, f)
	}
}

func TestActivationTransitionIndependentIntentSyncFailure(t *testing.T) {
	for _, stage := range []string{"file", "visible-parent"} {
		t.Run(stage, func(t *testing.T) {
			f := newActivationTransitionIndependentFixture(t, "meta")
			injected := errors.New("injected activation intent Sync failure")
			ops := defaultFirstStartActivationTransitionIO()
			if stage == "file" {
				ops.Durability.SyncFile = func(*os.File) error { return injected }
			} else {
				real := ops.Durability.SyncDir
				ops.Durability.SyncDir = func(path string) error {
					if _, err := os.Lstat(f.path); path == filepath.Dir(f.path) && err == nil {
						return injected
					}
					return real(path)
				}
			}
			got, err := prepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec, ops)
			if !errors.Is(err, injected) || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionIntent{}) {
				t.Fatalf("intent Sync returned evidence: %v %+v", err, got)
			}
			activationTransitionIndependentNoRelease(t, f)
			if stage == "file" {
				releasePlanIndependentAbsent(t, f.path)
				return
			}
			original := bytes.Clone(mustRead(t, f.path))
			ops = defaultFirstStartActivationTransitionIO()
			real := ops.Durability.SyncDir
			barrier := false
			ops.Durability.SyncDir = func(path string) error {
				err := real(path)
				if path == filepath.Dir(f.path) && err == nil {
					barrier = true
				}
				return err
			}
			if _, err := prepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec, ops); err != nil {
				t.Fatal(err)
			}
			if !barrier || !bytes.Equal(original, mustRead(t, f.path)) {
				t.Fatal("visible intent retry skipped parent Sync or changed bytes")
			}
			activationTransitionIndependentNoRelease(t, f)
		})
	}
}

func TestActivationTransitionIndependentPartialReleaseAndDurability(t *testing.T) {
	for _, stage := range []string{"inventory-file", "member-parent", "release-file", "release-parent", "second-release", "cancel-after-release"} {
		t.Run(stage, func(t *testing.T) {
			f := newActivationTransitionIndependentFixture(t, "auth")
			intent, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec)
			if err != nil {
				t.Fatal(err)
			}
			original := bytes.Clone(mustRead(t, f.path))
			injected := errors.New("injected activation release edge")
			ops := defaultFirstStartActivationTransitionIO()
			realFile, realDir, realRelease := ops.Durability.SyncFile, ops.Durability.SyncDir, ops.PublishRelease
			firstRoot := f.spec.AuthorityDirectories[f.nodes[0]]
			firstRelease := HashiCorpFirstStartActivationReleasePath(firstRoot)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failed, intentSynced, releases := false, false, 0
			ops.Durability.SyncFile = func(file *os.File) error {
				if !failed && ((stage == "inventory-file" && file.Name() == f.spec.InventoryPath) || (stage == "release-file" && file.Name() == firstRelease)) {
					failed = true
					return injected
				}
				return realFile(file)
			}
			ops.Durability.SyncDir = func(path string) error {
				if !failed && path == firstRoot {
					_, evidenceErr := os.Lstat(AuthorityConversionInventoryPath(firstRoot))
					_, releaseErr := os.Lstat(firstRelease)
					if (stage == "member-parent" && evidenceErr == nil) || (stage == "release-parent" && releaseErr == nil) {
						failed = true
						return injected
					}
				}
				err := realDir(path)
				if err == nil && path == filepath.Dir(f.path) {
					intentSynced = true
				}
				return err
			}
			ops.PublishRelease = func(path string, raw []byte) error {
				releases++
				if !intentSynced {
					t.Fatal("release before original intent Sync")
				}
				for _, node := range f.nodes {
					for _, item := range firstStartActivationTransitionEvidence(intent, f.spec.AuthorityDirectories[node]) {
						if !bytes.Equal(item.raw, mustRead(t, item.path)) {
							t.Fatal("release before all-member exact conversion evidence")
						}
					}
				}
				if stage == "second-release" && releases == 2 {
					failed = true
					return injected
				}
				if err := realRelease(path, raw); err != nil {
					return err
				}
				if stage == "cancel-after-release" && releases == 1 {
					failed = true
					cancel()
				}
				return nil
			}
			got, err := resumeHashiCorpFirstStartActivationTransition(ctx, f.path, f.spec.AuthorityDirectories, f.spec.StateDirectories, ops)
			want := injected
			if stage == "cancel-after-release" {
				want = context.Canceled
			}
			if !failed || !errors.Is(err, want) || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionResult{}) {
				t.Fatalf("failure returned evidence: failed=%t err=%v result=%+v", failed, err, got)
			}
			var firstRaw []byte
			var firstInfo os.FileInfo
			if _, err := os.Lstat(firstRelease); err == nil {
				firstRaw = bytes.Clone(mustRead(t, firstRelease))
				firstInfo, err = os.Lstat(firstRelease)
				if err != nil {
					t.Fatal(err)
				}
			}
			if releases == 0 {
				activationTransitionIndependentNoRelease(t, f)
			}
			result, err := ResumeHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec.AuthorityDirectories, f.spec.StateDirectories)
			if err != nil {
				t.Fatal(err)
			}
			if !result.ActivationReleased || result.Members != len(f.nodes) || result.IntentSHA256 != intent.SHA256 || !bytes.Equal(original, mustRead(t, f.path)) {
				t.Fatal("resume replaced original intent or incomplete result")
			}
			if firstInfo != nil {
				after, err := os.Lstat(firstRelease)
				if err != nil || !os.SameFile(firstInfo, after) || !bytes.Equal(firstRaw, mustRead(t, firstRelease)) {
					t.Fatalf("partial resume replaced original release: %v", err)
				}
			}
			for _, node := range f.nodes {
				releasePlanIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.spec.AuthorityDirectories[node]))
			}
		})
	}
}

func TestActivationTransitionIndependentDriftBeforeRelease(t *testing.T) {
	for _, stage := range []string{"inventory-raw-time", "last-member-origin", "last-member-bootstrap", "last-member-target", "source-payload", "source-artifact", "root-set", "output-inside-root", "output-inside-source", "intent-inside-root", "support-overlap", "symlink-parent", "changed-time"} {
		t.Run(stage, func(t *testing.T) {
			f := newActivationTransitionIndependentFixture(t, "meta")
			intent, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec)
			if err != nil {
				t.Fatal(err)
			}
			original := bytes.Clone(mustRead(t, f.path))
			last := f.nodes[len(f.nodes)-1]
			prepare := false
			write := func(path string, raw []byte) {
				t.Helper()
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			switch stage {
			case "inventory-raw-time":
				var inv HashiCorpTargetStateInventory
				if err := json.Unmarshal(intent.Artifacts.CompletedInventory, &inv); err != nil {
					t.Fatal(err)
				}
				inv.CreatedAt = f.spec.ReleaseAt.Add(time.Second).Format(time.RFC3339)
				sha, err := HashiCorpTargetStateInventorySHA256(f.spec.Target, inv)
				if err != nil || sha != intent.CompletedInventorySHA256 {
					t.Fatal("negative must retain old semantic digest")
				}
				write(f.spec.InventoryPath, mustJSON(t, inv))
			case "last-member-origin":
				write(HashiCorpFirstStartServingHistoryOriginPath(f.spec.AuthorityDirectories[last]), []byte("{}"))
			case "last-member-bootstrap":
				write(filepath.Join(f.spec.StateDirectories[last], "bootstrap-state.json"), []byte("{}"))
			case "last-member-target":
				write(HashiCorpTargetManifestPath(f.spec.AuthorityDirectories[last]), []byte("{}"))
			case "source-payload":
				write(AuthoritySnapshotImagePayloadPath(f.spec.SourceImageDirectory), []byte("changed-source-image"))
			case "source-artifact":
				write(AuthoritySnapshotImageArtifactPath(f.spec.SourceImageDirectory), []byte("{}"))
			case "root-set":
				delete(f.spec.AuthorityDirectories, last)
			case "output-inside-root":
				f.spec.InventoryPath = filepath.Join(f.spec.AuthorityDirectories[last], "unexpected-inventory.json")
				prepare = true
			case "output-inside-source":
				f.spec.InventoryPath = filepath.Join(f.spec.SourceImageDirectory, "unexpected-inventory.json")
				prepare = true
			case "intent-inside-root":
				f.path = filepath.Join(f.spec.AuthorityDirectories[last], "unexpected-intent.json")
				prepare = true
			case "support-overlap":
				f.spec.InventoryPath = f.spec.ReceiptPath
				prepare = true
			case "symlink-parent":
				link := filepath.Join(t.TempDir(), "linked-parent")
				if err := os.Symlink(filepath.Dir(f.spec.ReceiptPath), link); err != nil {
					t.Fatal(err)
				}
				f.spec.ReceiptPath = filepath.Join(link, filepath.Base(f.spec.ReceiptPath))
				prepare = true
			case "changed-time":
				f.spec.ReleaseAt = f.spec.ReleaseAt.Add(time.Second)
				prepare = true
			}
			if prepare {
				got, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec)
				if err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionIntent{}) {
					t.Fatalf("drifted prepare returned intent: %v", err)
				}
			} else {
				got, err := ResumeHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec.AuthorityDirectories, f.spec.StateDirectories)
				if err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionResult{}) {
					t.Fatalf("drifted resume returned release: %v", err)
				}
			}
			// Bind failure to the original path, even when the caller changed it.
			originalPath := filepath.Join(filepath.Dir(f.spec.SeedInventoryPath), "activation-intent.json")
			if !bytes.Equal(original, mustRead(t, originalPath)) {
				t.Fatal("refusal changed original activation intent")
			}
			for _, node := range f.nodes {
				r := filepath.Join(filepath.Dir(f.spec.SeedInventoryPath), node)
				releasePlanIndependentAbsent(t, HashiCorpFirstStartActivationReleasePath(r))
				releasePlanIndependentAbsent(t, AuthorityConversionReceiptPath(r))
			}
		})
	}
}

func TestActivationTransitionIndependentCanonicalBindings(t *testing.T) {
	f := newActivationTransitionIndependentFixture(t, "auth")
	intent, err := PrepareHashiCorpFirstStartActivationTransition(t.Context(), f.path, f.spec)
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Clone(mustRead(t, f.path))
	for _, stage := range []string{"trailing", "unknown", "inventory-identity", "inventory-bootstrap", "inventory-time", "member-complete", "foreign-root", "source-bytes"} {
		t.Run(stage, func(t *testing.T) {
			var changed HashiCorpFirstStartActivationTransitionIntent
			if err := json.Unmarshal(original, &changed); err != nil {
				t.Fatal(err)
			}
			if stage == "trailing" {
				if got, err := DecodeHashiCorpFirstStartActivationTransitionIntent(append(bytes.Clone(original), '\n')); err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionIntent{}) {
					t.Fatal("noncanonical trailing bytes accepted")
				}
				return
			}
			if stage == "unknown" {
				raw := append(bytes.Clone(original[:len(original)-1]), []byte(`,"unknown":1}`)...)
				if got, err := DecodeHashiCorpFirstStartActivationTransitionIntent(raw); err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionIntent{}) {
					t.Fatal("unknown field accepted")
				}
				return
			}
			switch stage {
			case "inventory-identity", "inventory-bootstrap", "inventory-time":
				var inv HashiCorpTargetStateInventory
				if err := json.Unmarshal(changed.Artifacts.CompletedInventory, &inv); err != nil {
					t.Fatal(err)
				}
				if stage == "inventory-identity" {
					inv.Members[0].IdentitySHA256 = strings.Repeat("0", 64)
				}
				if stage == "inventory-bootstrap" {
					inv.Members[0].BootstrapSHA256 = strings.Repeat("0", 64)
				}
				if stage == "inventory-time" {
					inv.CreatedAt = f.spec.ReleaseAt.Add(time.Second).Format(time.RFC3339)
				}
				r := &inv.Members[0]
				r.StateSHA256 = combinedStateDigest(r.IdentitySHA256, r.RaftStoreSHA256, r.BootstrapSHA256, r.SnapshotsSHA256)
				changed.Artifacts.CompletedInventory = mustJSON(t, inv)
				changed.CompletedInventoryRawSHA256 = nativeVerificationSHA(changed.Artifacts.CompletedInventory)
				changed.CompletedInventorySHA256, err = HashiCorpTargetStateInventorySHA256(f.spec.Target, inv)
				if err != nil {
					t.Fatal(err)
				}
				var release HashiCorpFirstStartActivationRelease
				if err := json.Unmarshal(changed.Artifacts.ActivationRelease, &release); err != nil {
					t.Fatal(err)
				}
				release.CompletedInventorySHA256 = changed.CompletedInventorySHA256
				changed.Artifacts.ActivationRelease = mustJSON(t, release)
			case "member-complete":
				member := changed.Artifacts.Members[f.nodes[0]]
				member.Complete = []byte(`{}`)
				changed.Artifacts.Members[f.nodes[0]] = member
			case "foreign-root":
				changed.AuthorityDirectories[f.nodes[0]] = filepath.Join(t.TempDir(), "foreign-root")
			case "source-bytes":
				var artifact AuthoritySnapshotImageArtifact
				if err := json.Unmarshal(changed.SourceImageArtifactBytes, &artifact); err != nil {
					t.Fatal(err)
				}
				artifact.ImageBytes++
				changed.SourceImageArtifactBytes = mustJSON(t, artifact)
			}
			// Rehash the outer envelope so the rejection proves a nested binding,
			// not merely the self SHA. This still supplies no source authentication.
			changed.SHA256 = ""
			changed.SHA256 = nativeVerificationSHA(mustJSON(t, changed))
			if got, err := DecodeHashiCorpFirstStartActivationTransitionIntent(mustJSON(t, changed)); err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartActivationTransitionIntent{}) {
				t.Fatalf("rehashed %s accepted", stage)
			}
		})
	}
	if !bytes.Equal(original, mustRead(t, f.path)) || intent.SHA256 == "" {
		t.Fatal("codec checks changed retained intent")
	}
}

func TestActivationTransitionIndependentAggregateBound(t *testing.T) {
	large := make([]byte, MaxHashiCorpFirstStartActivationTransitionBytes/2+1)
	intent := HashiCorpFirstStartActivationTransitionIntent{Format: hashicorpActivationTransitionIntentFormat, FormatVersion: 1, AuthorityService: "meta", RolloutMigrationID: strings.Repeat("a", migrationIdentityLength), Artifacts: HashiCorpInitializationTransitionArtifacts{AuthorityMigration: large, TargetManifest: large}}
	if raw, err := MarshalHashiCorpFirstStartActivationTransitionIntent(intent); !errors.Is(err, raftstore.ErrObservationLimit) || raw != nil {
		t.Fatalf("aggregate must fail before nested decode: %v", err)
	}
}
