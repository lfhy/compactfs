package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// These independent local tests create real fresh static-group WAL/snapshot
// and initializing bootstrap files through PrepareFreshStaticSnapshot. They
// do not run a product, convert a weighted WAL, or verify a whole-transition
// proof. The later typed complete marker and completion are explicit fixtures.
type servingHistoryIndependentFixture struct {
	conversion conversionReceiptFixture
	hold       HashiCorpFirstStartActivationHold
	roots      map[string]string
	states     map[string]string
	nodes      []string
	initial    map[string][]byte
	plan       string
	proof      []byte
	at         time.Time
}

type servingHistoryIndependentBootstrap struct {
	Engine              string `json:"engine"`
	FormatVersion       uint32 `json:"format_version"`
	ClusterID           string `json:"cluster_id"`
	NodeID              string `json:"node_id"`
	PeerNodeID          string `json:"peer_node_id,omitempty"`
	Incarnation         string `json:"incarnation,omitempty"`
	Epoch               uint64 `json:"epoch,omitempty"`
	GroupID             string `json:"group_id,omitempty"`
	Generation          uint64 `json:"generation,omitempty"`
	ConfigurationSHA256 string `json:"configuration_sha256,omitempty"`
	State               string `json:"state"`
}

func newServingHistoryIndependentFixture(t *testing.T, service string) servingHistoryIndependentFixture {
	t.Helper()
	f := servingHistoryIndependentFixture{conversion: newConversionReceiptFixture(t), roots: map[string]string{}, states: map[string]string{}, initial: map[string][]byte{}, plan: filepath.Join(t.TempDir(), "release-plan.json"), proof: []byte(`{"trusted_operator_fixture":"not-a-verified-whole-transition"}`), at: time.Date(2026, 12, 4, 16, 0, 0, 0, time.UTC)}
	payload, err := EncodeAuthoritySnapshotImage(f.conversion.image)
	if err != nil {
		t.Fatal(err)
	}
	members := make([]hashicorpraft.Member, 0, len(f.conversion.target.Members))
	for _, m := range f.conversion.target.Members {
		members = append(members, hashicorpraft.Member{ID: m.NodeID, Address: m.Address})
	}
	for _, m := range f.conversion.target.Members {
		root := t.TempDir()
		f.roots[m.NodeID] = root
		state := filepath.Join(root, hashicorpStateDirName)
		if err = os.Mkdir(state, 0700); err != nil {
			t.Fatal(err)
		}
		f.states[m.NodeID] = state
		f.nodes = append(f.nodes, m.NodeID)
		_, err = hashicorpraft.PrepareFreshStaticSnapshot(hashicorpraft.FreshSnapshotSpec{Dir: state, Identity: hashicorpraft.IdentitySpec{ClusterID: f.conversion.target.ClusterID, NodeID: m.NodeID, PeerNodeID: m.PeerNodeID, Incarnation: m.Incarnation, Epoch: m.Epoch, GroupID: f.conversion.target.GroupID, Generation: f.conversion.target.Generation, Members: members}, Payload: payload, PayloadSHA256: AuthoritySnapshotImageSHA256(payload)})
		if err != nil {
			t.Fatal(err)
		}
		f.initial[m.NodeID] = append([]byte(nil), mustRead(t, filepath.Join(state, "bootstrap-state.json"))...)
		var marker servingHistoryIndependentBootstrap
		if err = json.Unmarshal(f.initial[m.NodeID], &marker); err != nil {
			t.Fatal(err)
		}
		if marker.State != "initializing" || !bytes.Equal(mustJSON(t, marker), f.initial[m.NodeID]) {
			t.Fatal("fresh static import did not produce the exact typed initializing marker")
		}
	}
	sort.Strings(f.nodes)
	if len(f.nodes) < 3 {
		t.Fatal("history fixture needs three members for partial/full publication")
	}
	seed, err := inspectHashiCorpAuthoritySeed(f.conversion.target, f.states, f.at)
	if err != nil {
		t.Fatal(err)
	}
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(f.conversion.target, seed)
	if err != nil {
		t.Fatal(err)
	}
	f.hold, err = BuildHashiCorpFirstStartActivationHoldWithServingHistory(strings.Repeat("a", migrationIdentityLength), f.conversion.authority, f.conversion.target, strings.Repeat("b", 64), seedSHA, f.at, service)
	if err != nil {
		t.Fatal(err)
	}
	if f.hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion {
		t.Fatal("history builder did not opt in explicitly")
	}
	for _, node := range f.nodes {
		root := f.roots[node]
		if err = publishAuthorityMigration(root, f.conversion.authority, nil); err != nil {
			t.Fatal(err)
		}
		if err = PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(root), f.conversion.target); err != nil {
			t.Fatal(err)
		}
		sidecar, sidecarErr := BuildHashiCorpFirstStartRestore(f.conversion.authority, f.conversion.target, f.conversion.receipt, seed, node, f.at)
		if sidecarErr != nil {
			t.Fatal(sidecarErr)
		}
		if err = PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(root), sidecar); err != nil {
			t.Fatal(err)
		}
		if err = PublishHashiCorpFirstStartActivationHold(root, f.hold); err != nil {
			t.Fatal(err)
		}
		if err = PublishHashiCorpFirstStartServingHold(root, node, service); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f servingHistoryIndependentFixture) complete(t *testing.T) {
	t.Helper()
	for _, node := range f.nodes {
		var marker servingHistoryIndependentBootstrap
		if err := json.Unmarshal(f.initial[node], &marker); err != nil {
			t.Fatal(err)
		}
		marker.State = "complete"
		if err := os.WriteFile(filepath.Join(f.states[node], "bootstrap-state.json"), mustJSON(t, marker), 0600); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartActivationRelease(f.roots[node], f.hold, strings.Repeat("d", 64), f.at.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if err := PublishHashiCorpFirstStartActivationComplete(f.roots[f.nodes[0]], 9, f.at.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
}

func (f servingHistoryIndependentFixture) read(t *testing.T, node, service string) HashiCorpFirstStartServingHistory {
	t.Helper()
	got, err := ReadHashiCorpFirstStartServingHistory(context.Background(), f.roots[node], node, service)
	if err != nil {
		t.Fatal(err)
	}
	holdSHA, err := HashiCorpFirstStartActivationHoldSHA256(f.hold)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := LoadHashiCorpFirstStartServingHold(HashiCorpFirstStartServingHoldPath(f.roots[node]))
	if err != nil {
		t.Fatal(err)
	}
	leafSHA, err := HashiCorpFirstStartServingHoldSHA256(leaf)
	if err != nil {
		t.Fatal(err)
	}
	if got.Version != 1 || got.NodeID != node || got.AuthorityService != service || got.OriginSHA256 != firstStartServingSHA(mustRead(t, HashiCorpFirstStartServingHistoryOriginPath(f.roots[node]))) || got.ActivationHoldSHA256 != holdSHA || got.ServingHoldSHA256 != leafSHA || got.SeedInventorySHA256 != f.hold.SeedInventorySHA256 || got.BootstrapSHA256 != firstStartServingSHA(f.initial[node]) {
		t.Fatalf("history lost its original initialization binding: %+v", got)
	}
	return got
}

func servingHistoryIndependentZero(t *testing.T, got HashiCorpFirstStartServingHistory, err error) {
	t.Helper()
	if err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartServingHistory{}) {
		t.Fatalf("history error leaked a result: got=%+v err=%v", got, err)
	}
}

func servingHistoryIndependentAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected publication %s: %v", path, err)
	}
}

// Fail only after the intent has actually become visible: the earlier origin
// resynchronization uses the same parent directory and must complete normally.
func servingHistoryIndependentIntentDirFailure(root string, fallback func(string) error, failure error) func(string) error {
	return func(path string) error {
		if path == root {
			if _, err := os.Lstat(HashiCorpFirstStartServingHistoryIntentPath(root)); err == nil {
				return failure
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return fallback(path)
	}
}

func servingHistoryIndependentHeld(t *testing.T, root, node, service string) {
	t.Helper()
	gate, err := NewHashiCorpFirstStartServingGate(root, node, service)
	if err != nil {
		t.Fatal(err)
	}
	if err = gate.Check(context.Background()); !errors.Is(err, ErrFirstStartServingHeld) {
		t.Fatalf("new gate did not stay held: %v", err)
	}
}

func TestFirstStartServingHistoryIndependentOriginAndColdReopen(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f := newServingHistoryIndependentFixture(t, service)
			node := f.nodes[0]
			root := f.roots[node]
			origin := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingHistoryOriginPath(root))...)
			before := f.read(t, node, service)
			if before.AuthorizationAttempted || before.Granted || before.AuthorizationSHA256 != "" {
				t.Fatalf("fresh history already authorized: %+v", before)
			}
			if err := PublishHashiCorpFirstStartServingHold(root, node, service); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(origin, mustRead(t, HashiCorpFirstStartServingHistoryOriginPath(root))) {
				t.Fatal("origin exact retry changed bytes")
			}
			f.complete(t)
			if got := f.read(t, node, service); got.AuthorizationAttempted || got.Granted {
				t.Fatal("completion was mistaken for serving authorization")
			}
			servingHistoryIndependentHeld(t, root, node, service)
			if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, node, service, root, firstStartServingSHA(f.proof), f.at.Add(3*time.Minute)); err != nil {
				t.Fatal(err)
			}
			grant := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingAuthorizationPath(root))...)
			intent := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(root))...)
			issued := f.read(t, node, service)
			if !issued.AuthorizationAttempted || !issued.Granted || issued.AuthorizationSHA256 != firstStartServingSHA(grant) {
				t.Fatalf("real publication was not recorded: %+v", issued)
			}
			if err := os.Remove(HashiCorpFirstStartServingAuthorizationPath(root)); err != nil {
				t.Fatal(err)
			}
			deleted := f.read(t, node, service)
			if !deleted.AuthorizationAttempted || deleted.Granted || deleted.AuthorizationSHA256 != issued.AuthorizationSHA256 {
				t.Fatalf("grant deletion erased durable attempt history: %+v", deleted)
			}
			servingHistoryIndependentHeld(t, root, node, service)
			if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, node, service, root, firstStartServingSHA(f.proof), f.at.Add(3*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(grant, mustRead(t, HashiCorpFirstStartServingAuthorizationPath(root))) || !bytes.Equal(intent, mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(root))) || !bytes.Equal(origin, mustRead(t, HashiCorpFirstStartServingHistoryOriginPath(root))) {
				t.Fatal("cold retry changed fixed history or authorization")
			}
			gate, err := NewHashiCorpFirstStartServingGate(root, node, service)
			if err != nil {
				t.Fatal(err)
			}
			if err = gate.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFirstStartServingHistoryIndependentNoCompletedRetrofit(t *testing.T) {
	f := newServingHistoryIndependentFixture(t, "meta")
	f.complete(t)
	node := f.nodes[0]
	root := f.roots[node]
	if err := os.Remove(HashiCorpFirstStartServingHistoryOriginPath(root)); err != nil {
		t.Fatal(err)
	}
	got, err := ReadHashiCorpFirstStartServingHistory(context.Background(), root, node, "meta")
	servingHistoryIndependentZero(t, got, err)
	if _, err = NewHashiCorpFirstStartServingGate(root, node, "meta"); err == nil {
		t.Fatal("completed root opened without its original history")
	}
	if err = PublishHashiCorpFirstStartServingHold(root, node, "meta"); err == nil {
		t.Fatal("completed root fabricated a replacement origin")
	}
	if err = PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, node, "meta", root, firstStartServingSHA(f.proof), f.at); err == nil {
		t.Fatal("authorization bypassed missing origin")
	}
	servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryOriginPath(root))
	servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryIntentPath(root))
	servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(root))
}

func TestFirstStartServingHistoryIndependentStrictOrigin(t *testing.T) {
	for _, kind := range []string{"foreign-node", "unknown-field", "duplicate-field", "null", "trailing-data", "unknown-version", "oversize", "symlink", "symlink-ancestor", "missing-bootstrap", "foreign-bootstrap", "unknown-bootstrap", "wrong-node", "wrong-service", "canceled", "nil-context"} {
		t.Run(kind, func(t *testing.T) {
			f := newServingHistoryIndependentFixture(t, "auth")
			node := f.nodes[0]
			root := f.roots[node]
			path := HashiCorpFirstStartServingHistoryOriginPath(root)
			raw := append([]byte(nil), mustRead(t, path)...)
			ctx := context.Background()
			service := "auth"
			switch kind {
			case "foreign-node":
				raw = mustRead(t, HashiCorpFirstStartServingHistoryOriginPath(f.roots[f.nodes[1]]))
			case "unknown-field":
				raw = append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unexpected":true}`)...)
			case "duplicate-field":
				raw = append([]byte(`{"node_id":"duplicate",`), raw[1:]...)
			case "null":
				raw = []byte("null")
			case "trailing-data":
				raw = append(raw, []byte(" {}")...)
			case "unknown-version":
				before := []byte(`"format_version":1`)
				if bytes.Count(raw, before) != 1 {
					t.Fatal("origin version fixture is not the expected canonical v1")
				}
				raw = bytes.Replace(raw, before, []byte(`"format_version":999`), 1)
			case "oversize":
				raw = bytes.Repeat([]byte("x"), 17<<10)
			case "symlink":
				target := filepath.Join(t.TempDir(), "outside-origin")
				if err := os.WriteFile(target, raw, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, path); err != nil {
					t.Fatal(err)
				}
			case "symlink-ancestor":
				alias := filepath.Join(t.TempDir(), "aliased-root")
				if err := os.Symlink(root, alias); err != nil {
					t.Fatal(err)
				}
				root = alias
			case "missing-bootstrap":
				if err := os.Remove(filepath.Join(f.states[f.nodes[0]], "bootstrap-state.json")); err != nil {
					t.Fatal(err)
				}
			case "foreign-bootstrap":
				if err := os.WriteFile(filepath.Join(f.states[f.nodes[0]], "bootstrap-state.json"), f.initial[f.nodes[1]], 0600); err != nil {
					t.Fatal(err)
				}
			case "unknown-bootstrap":
				bootstrap := f.initial[node]
				bootstrap = append(append([]byte(nil), bootstrap[:len(bootstrap)-1]...), []byte(`,"unexpected":true}`)...)
				if err := os.WriteFile(filepath.Join(f.states[f.nodes[0]], "bootstrap-state.json"), bootstrap, 0600); err != nil {
					t.Fatal(err)
				}
			case "wrong-node":
				node = f.nodes[1]
			case "wrong-service":
				service = "meta"
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "nil-context":
				ctx = nil
			}
			if kind == "foreign-node" || kind == "unknown-field" || kind == "duplicate-field" || kind == "null" || kind == "trailing-data" || kind == "unknown-version" || kind == "oversize" {
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := ReadHashiCorpFirstStartServingHistory(ctx, root, node, service)
			servingHistoryIndependentZero(t, got, err)
			servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryIntentPath(root))
			servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(root))
		})
	}
}

func TestFirstStartServingHistoryIndependentIntentSyncAndExactRetry(t *testing.T) {
	f := newServingHistoryIndependentFixture(t, "meta")
	f.complete(t)
	node := f.nodes[0]
	root := f.roots[node]
	failure := errors.New("independent intent directory Sync failure")
	ops := defaultFirstStartServingReleaseIO()
	grantCalls := 0
	basePublish := ops.PublishGrant
	ops.PublishGrant = func(path string, raw []byte) error { grantCalls++; return basePublish(path, raw) }
	baseSyncDir := ops.SyncDir
	ops.SyncDir = servingHistoryIndependentIntentDirFailure(root, baseSyncDir, failure)
	err := publishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(context.Background(), root, node, "meta", root, firstStartServingSHA(f.proof), f.at, ops)
	if !errors.Is(err, failure) || grantCalls != 0 {
		t.Fatalf("intent durability failure reached grant: calls=%d err=%v", grantCalls, err)
	}
	intent := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(root))...)
	servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(root))
	history := f.read(t, node, "meta")
	if !history.AuthorizationAttempted || history.Granted {
		t.Fatalf("visible failed-Sync intent did not conservatively record attempted publication: %+v", history)
	}
	servingHistoryIndependentHeld(t, root, node, "meta")
	ops = defaultFirstStartServingReleaseIO()
	fileSyncs := 0
	baseSyncFile := ops.SyncFile
	ops.SyncFile = func(file *os.File) error {
		if file.Name() == HashiCorpFirstStartServingHistoryIntentPath(root) {
			fileSyncs++
			return failure
		}
		return baseSyncFile(file)
	}
	err = publishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(context.Background(), root, node, "meta", root, firstStartServingSHA(f.proof), f.at, ops)
	if !errors.Is(err, failure) || fileSyncs == 0 {
		t.Fatalf("exact retry skipped final intent file Sync: syncs=%d err=%v", fileSyncs, err)
	}
	servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(root))
	if err = PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, node, "meta", root, firstStartServingSHA(f.proof), f.at); err != nil {
		t.Fatal(err)
	}
	grant := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingAuthorizationPath(root))...)
	if !bytes.Equal(intent, mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(root))) {
		t.Fatal("retry replaced original intent bytes")
	}
	for _, change := range []string{"proof", "time"} {
		proof, at := firstStartServingSHA(f.proof), f.at
		if change == "proof" {
			proof = strings.Repeat("e", 64)
		} else {
			at = at.Add(time.Second)
		}
		if err = PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, node, "meta", root, proof, at); !errors.Is(err, ErrMigrationFork) {
			t.Fatalf("%s mutation did not fail no-replace: %v", change, err)
		}
	}
	if !bytes.Equal(intent, mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(root))) || !bytes.Equal(grant, mustRead(t, HashiCorpFirstStartServingAuthorizationPath(root))) {
		t.Fatal("conflicting retry changed original publication")
	}
}

func TestFirstStartServingHistoryIndependentGrantRequiresOriginalIntent(t *testing.T) {
	for _, kind := range []string{"missing", "foreign", "unknown", "oversize", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			f := newServingHistoryIndependentFixture(t, "auth")
			f.complete(t)
			for _, node := range f.nodes[:2] {
				if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(f.roots[node], node, "auth", f.roots[f.nodes[0]], firstStartServingSHA(f.proof), f.at); err != nil {
					t.Fatal(err)
				}
			}
			node := f.nodes[0]
			root := f.roots[node]
			path := HashiCorpFirstStartServingHistoryIntentPath(root)
			grant := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingAuthorizationPath(root))...)
			raw := append([]byte(nil), mustRead(t, path)...)
			switch kind {
			case "missing":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "foreign":
				raw = mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(f.roots[f.nodes[1]]))
			case "unknown":
				raw = append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unexpected":true}`)...)
			case "oversize":
				raw = bytes.Repeat([]byte("z"), 17<<10)
			case "symlink":
				outside := filepath.Join(t.TempDir(), "intent")
				if err := os.WriteFile(outside, raw, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, path); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "foreign" || kind == "unknown" || kind == "oversize" {
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := ReadHashiCorpFirstStartServingHistory(context.Background(), root, node, "auth")
			servingHistoryIndependentZero(t, got, err)
			if gate, gateErr := NewHashiCorpFirstStartServingGate(root, node, "auth"); gateErr == nil {
				if err = gate.Check(context.Background()); err == nil {
					t.Fatal("valid grant bypassed missing or invalid original intent")
				}
			}
			if err = PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, node, "auth", f.roots[f.nodes[0]], firstStartServingSHA(f.proof), f.at); err == nil {
				t.Fatal("existing grant retrofitted a missing/foreign/invalid intent")
			}
			if kind == "missing" {
				servingHistoryIndependentAbsent(t, path)
			}
			if !bytes.Equal(grant, mustRead(t, HashiCorpFirstStartServingAuthorizationPath(root))) {
				t.Fatal("failed history validation replaced grant")
			}
		})
	}
}

func TestFirstStartServingHistoryIndependentPlanDurableBeforeAnyGrant(t *testing.T) {
	f := newServingHistoryIndependentFixture(t, "meta")
	f.complete(t)
	plan, err := PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(context.Background(), f.plan, f.roots, "meta", f.roots[f.nodes[0]], f.proof, f.at)
	if err != nil {
		t.Fatal(err)
	}
	planRaw := append([]byte(nil), mustRead(t, f.plan)...)
	for _, node := range f.nodes {
		got := f.read(t, node, "meta")
		if got.AuthorizationAttempted || got.Granted {
			t.Fatal("Prepare issued serving intent or grant")
		}
		servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryIntentPath(f.roots[node]))
	}
	failure := errors.New("independent second grant refusal")
	ops := defaultFirstStartServingReleaseIO()
	basePublish := ops.PublishGrant
	grantCalls := 0
	ops.PublishGrant = func(path string, raw []byte) error {
		grantCalls++
		if grantCalls == 2 {
			return failure
		}
		return basePublish(path, raw)
	}
	result, err := resumeHashiCorpFirstStartServingRelease(context.Background(), f.plan, f.roots, ops)
	if !errors.Is(err, failure) || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) || grantCalls != 2 {
		t.Fatalf("partial publication did not stop exactly at failed grant: %+v calls=%d err=%v", result, grantCalls, err)
	}
	for i, node := range f.nodes {
		got := f.read(t, node, "meta")
		if got.AuthorizationAttempted != (i < 2) || got.Granted != (i == 0) {
			t.Fatalf("partial attempt/grant history differs for member %d: %+v", i, got)
		}
	}
	firstGrant := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[f.nodes[0]]))...)
	firstIntent := append([]byte(nil), mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(f.roots[f.nodes[0]]))...)
	complete := append([]byte(nil), mustRead(t, HashiCorpFirstStartActivationCompletePath(f.roots[f.nodes[0]]))...)
	if err = PublishHashiCorpFirstStartActivationComplete(f.roots[f.nodes[0]], 10, f.at.Add(5*time.Minute)); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("old immutable Complete publisher changed behavior: %v", err)
	}
	if !bytes.Equal(complete, mustRead(t, HashiCorpFirstStartActivationCompletePath(f.roots[f.nodes[0]]))) {
		t.Fatal("a later term rewrote immutable completion")
	}
	result, err = ResumeHashiCorpFirstStartServingRelease(context.Background(), f.plan, f.roots)
	if err != nil || !result.Complete || result.PlanSHA256 != plan.SHA256 || result.Members != len(f.nodes) {
		t.Fatalf("fixed partial plan did not resume: %+v %v", result, err)
	}
	if !bytes.Equal(planRaw, mustRead(t, f.plan)) || !bytes.Equal(firstGrant, mustRead(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[f.nodes[0]]))) || !bytes.Equal(firstIntent, mustRead(t, HashiCorpFirstStartServingHistoryIntentPath(f.roots[f.nodes[0]]))) {
		t.Fatal("resume rebuilt original plan, intent, proof, time, or grant")
	}
	for i, node := range f.nodes {
		got := f.read(t, node, "meta")
		if !got.AuthorizationAttempted || !got.Granted || got.AuthorizationSHA256 != plan.Members[i].AuthorizationSHA256 {
			t.Fatalf("complete plan member history differs: %+v", got)
		}
		if !bytes.Equal(mustRead(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node])), plan.Members[i].AuthorizationBytes) {
			t.Fatal("grant differs from fixed plan bytes")
		}
	}
	if err = os.Remove(HashiCorpFirstStartServingAuthorizationPath(f.roots[f.nodes[0]])); err != nil {
		t.Fatal(err)
	}
	servingHistoryIndependentHeld(t, f.roots[f.nodes[0]], f.nodes[0], "meta")
	if got := f.read(t, f.nodes[0], "meta"); !got.AuthorizationAttempted || got.Granted {
		t.Fatal("completed plan sidecar erased deleted-grant attempt history")
	}
	if result, err = ResumeHashiCorpFirstStartServingRelease(context.Background(), f.plan, f.roots); err != nil || !result.Complete {
		t.Fatalf("exact recovery of a deleted grant failed: %+v %v", result, err)
	}
}

func TestFirstStartServingHistoryIndependentPlanIntentFailureAndConflict(t *testing.T) {
	for _, kind := range []string{"intent-sync", "foreign-intent"} {
		t.Run(kind, func(t *testing.T) {
			f := newServingHistoryIndependentFixture(t, "auth")
			f.complete(t)
			if _, err := PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(context.Background(), f.plan, f.roots, "auth", f.roots[f.nodes[0]], f.proof, f.at); err != nil {
				t.Fatal(err)
			}
			failure := errors.New("independent intent Sync refusal")
			if kind == "foreign-intent" {
				node := f.nodes[1]
				ops := defaultFirstStartServingReleaseIO()
				base := ops.SyncDir
				ops.SyncDir = servingHistoryIndependentIntentDirFailure(f.roots[node], base, failure)
				if err := publishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(context.Background(), f.roots[node], node, "auth", f.roots[f.nodes[0]], strings.Repeat("e", 64), f.at, ops); !errors.Is(err, failure) {
					t.Fatalf("failed to establish real conflicting intent without grant: %v", err)
				}
			}
			ops := defaultFirstStartServingReleaseIO()
			grantCalls := 0
			basePublish := ops.PublishGrant
			ops.PublishGrant = func(path string, raw []byte) error { grantCalls++; return basePublish(path, raw) }
			if kind == "intent-sync" {
				base := ops.SyncDir
				ops.SyncDir = servingHistoryIndependentIntentDirFailure(f.roots[f.nodes[0]], base, failure)
			}
			got, err := resumeHashiCorpFirstStartServingRelease(context.Background(), f.plan, f.roots, ops)
			if err == nil || !reflect.DeepEqual(got, HashiCorpFirstStartServingReleaseResult{}) || grantCalls != 0 {
				t.Fatalf("known intent conflict/durability failure reached any grant: %+v calls=%d err=%v", got, grantCalls, err)
			}
			for _, node := range f.nodes {
				servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
			}
			if kind == "foreign-intent" {
				servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryIntentPath(f.roots[f.nodes[0]]))
			} else {
				history := f.read(t, f.nodes[0], "auth")
				if !history.AuthorizationAttempted || history.Granted {
					t.Fatal("failed-Sync plan lost visible attempt history")
				}
				if got, err = ResumeHashiCorpFirstStartServingRelease(context.Background(), f.plan, f.roots); err != nil || !got.Complete {
					t.Fatalf("plan did not retry durable intent: %+v %v", got, err)
				}
			}
		})
	}
}

func TestFirstStartServingHistoryIndependentLegacyAndCancellation(t *testing.T) {
	_, _, roots := firstStartServingFixture(t, "meta")
	nodes := make([]string, 0, len(roots))
	for node := range roots {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	root, node := roots[nodes[0]], nodes[0]
	servingHistoryIndependentHeld(t, root, node, "meta")
	servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryOriginPath(root))
	servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryIntentPath(root))
	f := newServingHistoryIndependentFixture(t, "meta")
	if err := os.WriteFile(HashiCorpFirstStartServingHistoryOriginPath(root), mustRead(t, HashiCorpFirstStartServingHistoryOriginPath(f.roots[f.nodes[0]])), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewHashiCorpFirstStartServingGate(root, node, "meta"); err == nil {
		t.Fatal("legacy protocol accepted mixed history origin")
	}
	f.complete(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := ReadHashiCorpFirstStartServingHistory(ctx, f.roots[f.nodes[0]], f.nodes[0], "meta")
	servingHistoryIndependentZero(t, got, err)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation cause lost: %v", err)
	}
	if err = publishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(ctx, f.roots[f.nodes[0]], f.nodes[0], "meta", f.roots[f.nodes[0]], firstStartServingSHA(f.proof), f.at, defaultFirstStartServingReleaseIO()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled direct publication did not stop: %v", err)
	}
	for _, node := range f.nodes {
		servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryIntentPath(f.roots[node]))
		servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
	}
}

func TestFirstStartServingHistoryIndependentProtocolOneCanonicalUnchanged(t *testing.T) {
	_, hold, roots := firstStartServingFixture(t, "auth")
	expected := struct {
		Format                 string `json:"format"`
		FormatVersion          uint32 `json:"format_version"`
		RolloutMigrationID     string `json:"rollout_migration_id"`
		AuthorityMigrationID   string `json:"authority_migration_id"`
		TargetMigrationID      string `json:"target_migration_id"`
		TargetDigest           string `json:"target_digest"`
		BundleSHA256           string `json:"bundle_sha256"`
		SeedInventorySHA256    string `json:"seed_inventory_sha256"`
		CreatedAt              string `json:"created_at"`
		RequireServing         bool   `json:"require_serving,omitempty"`
		AuthorityService       string `json:"authority_service,omitempty"`
		ServingProtocolVersion uint32 `json:"serving_protocol_version,omitempty"`
	}{hold.Format, 2, hold.RolloutMigrationID, hold.AuthorityMigrationID, hold.TargetMigrationID, hold.TargetDigest, hold.BundleSHA256, hold.SeedInventorySHA256, hold.CreatedAt, true, "auth", 1}
	raw, err := MarshalHashiCorpFirstStartActivationHold(hold)
	if err != nil || !bytes.Equal(raw, mustJSON(t, expected)) {
		t.Fatalf("old protocol1 v2 activation anchor bytes changed: %v", err)
	}
	nodes := make([]string, 0, len(roots))
	for node := range roots {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	for _, node := range nodes {
		if err = PublishHashiCorpFirstStartActivationRelease(roots[node], hold, strings.Repeat("d", 64), time.Date(2026, 12, 4, 17, 0, 0, 0, time.UTC)); err != nil {
			t.Fatal(err)
		}
	}
	if err = PublishHashiCorpFirstStartActivationComplete(roots[nodes[0]], 9, time.Date(2026, 12, 4, 17, 1, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	for _, node := range nodes {
		at := time.Date(2026, 12, 4, 17, 2, 0, 0, time.UTC)
		expectedAuth, _, buildErr := buildHashiCorpFirstStartServingAuthorizationForVerifiedTransition(roots[node], node, "auth", roots[nodes[0]], strings.Repeat("e", 64), at)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		if err = PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(roots[node], node, "auth", roots[nodes[0]], strings.Repeat("e", 64), at); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(mustRead(t, HashiCorpFirstStartServingAuthorizationPath(roots[node])), mustJSON(t, expectedAuth)) {
			t.Fatal("protocol1 authorization canonical bytes changed")
		}
		servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryOriginPath(roots[node]))
		servingHistoryIndependentAbsent(t, HashiCorpFirstStartServingHistoryIntentPath(roots[node]))
		gate, gateErr := NewHashiCorpFirstStartServingGate(roots[node], node, "auth")
		if gateErr != nil {
			t.Fatal(gateErr)
		}
		if err = gate.Check(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
