package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// These are independent local publication/lifecycle tests. The Complete and
// proof bytes are explicit trusted-operator fixtures, never an assertion that
// runtime has independently verified a whole-target transition. t.TempDir is
// supplied by the runner's owned disk2/disk4 TMPDIR; no live runtime is started.
type releasePlanIndependentFixture struct {
	roots      map[string]string
	nodes      []string
	completion string
	planPath   string
	proof      []byte
	at         time.Time
}

func newReleasePlanIndependentFixture(t *testing.T, service string) releasePlanIndependentFixture {
	t.Helper()
	_, hold, roots := firstStartServingFixture(t, service)
	nodes := make([]string, 0, len(roots))
	for node := range roots {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	if len(nodes) < 2 {
		t.Fatal("release plan fixture requires at least two target members")
	}
	at := time.Date(2026, 12, 4, 9, 2, 0, 0, time.UTC)
	for _, node := range nodes {
		if err := PublishHashiCorpFirstStartActivationRelease(roots[node], hold, strings.Repeat("d", 64), at.Add(-2*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	completion := roots[nodes[0]]
	if err := PublishHashiCorpFirstStartActivationComplete(completion, 9, at.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	return releasePlanIndependentFixture{roots: roots, nodes: nodes, completion: completion, planPath: filepath.Join(t.TempDir(), "fixed-release-plan.json"), proof: []byte(`{"operator_fixture":"not-a-runtime-verified-transition"}`), at: at}
}

func releasePlanIndependentAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no publication at %s: %v", path, err)
	}
}

func releasePlanIndependentNoGrants(t *testing.T, f releasePlanIndependentFixture) {
	t.Helper()
	for _, node := range f.nodes {
		releasePlanIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
	}
}

func releasePlanIndependentMap(roots map[string]string) map[string]string {
	out := make(map[string]string, len(roots))
	for node, root := range roots {
		out[node] = root
	}
	return out
}

func releasePlanIndependentPrepare(t *testing.T, f releasePlanIndependentFixture, service string) HashiCorpFirstStartServingReleasePlan {
	t.Helper()
	plan, err := PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(context.Background(), f.planPath, f.roots, service, f.completion, f.proof, f.at)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, f.planPath), mustJSON(t, plan)) {
		t.Fatal("returned plan differs from published canonical bytes")
	}
	releasePlanIndependentNoGrants(t, f)
	releasePlanIndependentAbsent(t, f.planPath+".complete")
	return plan
}

func releasePlanIndependentCheckGrants(t *testing.T, f releasePlanIndependentFixture, service string, originalProof []byte, completion HashiCorpFirstStartActivationComplete) {
	t.Helper()
	sum := sha256.Sum256(originalProof)
	for _, node := range f.nodes {
		auth, err := LoadHashiCorpFirstStartServingAuthorization(HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
		if err != nil {
			t.Fatal(err)
		}
		if auth.TransitionProofSetSHA256 != hex.EncodeToString(sum[:]) || auth.AuthorizedAt != f.at.Format(time.RFC3339) || auth.CompletionNodeID != f.nodes[0] || !reflect.DeepEqual(auth.Completion, completion) {
			t.Fatalf("grant did not preserve fixed proof/time/producer/completion: %+v", auth)
		}
		gate, err := NewHashiCorpFirstStartServingGate(f.roots[node], node, service)
		if err != nil {
			t.Fatal(err)
		}
		if err := gate.Check(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFirstStartServingReleaseIndependentPlanBeforeGrant(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f := newReleasePlanIndependentFixture(t, service)
			plan := releasePlanIndependentPrepare(t, f, service)
			planRaw := bytes.Clone(mustRead(t, f.planPath))
			proof := bytes.Clone(f.proof)
			marker, err := LoadHashiCorpFirstStartActivationComplete(HashiCorpFirstStartActivationCompletePath(f.completion))
			if err != nil {
				t.Fatal(err)
			}
			f.proof[0] ^= 1
			if !bytes.Equal(mustJSON(t, plan), planRaw) {
				t.Fatal("caller proof mutation changed returned plan")
			}
			io := defaultFirstStartServingReleaseIO()
			realSyncFile, realSyncDir, realPublish := io.SyncFile, io.SyncDir, io.PublishGrant
			planFileSynced, planDirectorySynced := false, false
			io.SyncFile = func(fd *os.File) error {
				err := realSyncFile(fd)
				if err == nil && fd.Name() == f.planPath {
					planFileSynced = true
				}
				return err
			}
			io.SyncDir = func(path string) error {
				err := realSyncDir(path)
				if err == nil && path == filepath.Dir(f.planPath) && planFileSynced {
					planDirectorySynced = true
				}
				return err
			}
			io.PublishGrant = func(path string, raw []byte) error {
				if !planFileSynced || !planDirectorySynced {
					return errors.New("grant attempted before retry plan file+directory barriers")
				}
				if !bytes.Equal(mustRead(t, f.planPath), planRaw) {
					return errors.New("fixed plan changed before publication")
				}
				return realPublish(path, raw)
			}
			if _, err := resumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots, io); err != nil {
				t.Fatal(err)
			}
			if !planFileSynced || !planDirectorySynced {
				t.Fatal("resume did not reestablish the plan barriers")
			}
			releasePlanIndependentCheckGrants(t, f, service, proof, marker)
			completeRaw := bytes.Clone(mustRead(t, f.planPath+".complete"))
			before := make(map[string][]byte)
			for _, node := range f.nodes {
				before[node] = bytes.Clone(mustRead(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node])))
			}
			if _, err := ResumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(mustRead(t, f.planPath), planRaw) || !bytes.Equal(mustRead(t, f.planPath+".complete"), completeRaw) {
				t.Fatal("exact full retry changed plan/completion bytes")
			}
			for _, node := range f.nodes {
				if !bytes.Equal(mustRead(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node])), before[node]) {
					t.Fatal("exact retry changed grant bytes")
				}
			}
		})
	}
}

func TestFirstStartServingReleaseIndependentVisiblePlanSyncFailure(t *testing.T) {
	f := newReleasePlanIndependentFixture(t, "meta")
	injected := errors.New("injected visible plan directory Sync failure")
	io := defaultFirstStartServingReleaseIO()
	realSyncDir := io.SyncDir
	failed := false
	io.SyncDir = func(path string) error {
		if path == filepath.Dir(f.planPath) {
			if _, err := os.Lstat(f.planPath); err == nil && !failed {
				failed = true
				return injected
			}
		}
		return realSyncDir(path)
	}
	plan, err := prepareHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots, "meta", f.completion, f.proof, f.at, io)
	if !errors.Is(err, injected) || !reflect.DeepEqual(plan, HashiCorpFirstStartServingReleasePlan{}) || !failed {
		t.Fatalf("visible-plan Sync error/result mismatch: err=%v plan=%+v failed=%v", err, plan, failed)
	}
	planRaw := bytes.Clone(mustRead(t, f.planPath))
	releasePlanIndependentNoGrants(t, f)
	releasePlanIndependentAbsent(t, f.planPath+".complete")
	// A visible name after failed parent Sync is not itself a durability proof.
	// Retry must actually redo the barriers before allowing the first grant.
	io = defaultFirstStartServingReleaseIO()
	realSyncDir = io.SyncDir
	realPublish := io.PublishGrant
	retriedPlanBarrier := false
	io.SyncDir = func(path string) error {
		err := realSyncDir(path)
		if err == nil && path == filepath.Dir(f.planPath) {
			retriedPlanBarrier = true
		}
		return err
	}
	io.PublishGrant = func(path string, raw []byte) error {
		if !retriedPlanBarrier {
			return errors.New("visible plan was trusted without directory Sync retry")
		}
		return realPublish(path, raw)
	}
	if _, err := resumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots, io); err != nil {
		t.Fatal(err)
	}
	if !retriedPlanBarrier || !bytes.Equal(mustRead(t, f.planPath), planRaw) {
		t.Fatal("failed-plan recovery replaced bytes or skipped directory barrier")
	}
}

func TestFirstStartServingReleaseIndependentPartialFixedResume(t *testing.T) {
	f := newReleasePlanIndependentFixture(t, "auth")
	releasePlanIndependentPrepare(t, f, "auth")
	planRaw := bytes.Clone(mustRead(t, f.planPath))
	proof := bytes.Clone(f.proof)
	completionPath := HashiCorpFirstStartActivationCompletePath(f.completion)
	completionRaw := bytes.Clone(mustRead(t, completionPath))
	marker, err := LoadHashiCorpFirstStartActivationComplete(completionPath)
	if err != nil {
		t.Fatal(err)
	}
	io := defaultFirstStartServingReleaseIO()
	realPublish := io.PublishGrant
	injected := errors.New("injected second-member publication failure")
	calls := 0
	io.PublishGrant = func(path string, raw []byte) error {
		calls++
		if calls == 2 {
			return injected
		}
		return realPublish(path, raw)
	}
	result, err := resumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots, io)
	if !errors.Is(err, injected) || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) || calls != 2 {
		t.Fatalf("partial result: err=%v result=%+v calls=%d", err, result, calls)
	}
	firstPath := HashiCorpFirstStartServingAuthorizationPath(f.roots[f.nodes[0]])
	firstRaw := bytes.Clone(mustRead(t, firstPath))
	firstInfo, err := os.Lstat(firstPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range f.nodes[1:] {
		releasePlanIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
	}
	releasePlanIndependentAbsent(t, f.planPath+".complete")
	// Another member can later carry a newer completion fixture, just as the
	// real product tests exercise a new leader. Resume must not reselect it.
	if err := PublishHashiCorpFirstStartActivationComplete(f.roots[f.nodes[1]], 12, f.at.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationComplete(f.completion, 12, f.at.Add(time.Hour)); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("old immutable publisher changed historical Complete: %v", err)
	}
	if !bytes.Equal(mustRead(t, completionPath), completionRaw) {
		t.Fatal("historical Complete changed")
	}
	f.proof = []byte("a later operator observation must not replace the fixed plan")
	if _, err := ResumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, firstPath), firstRaw) || !bytes.Equal(mustRead(t, f.planPath), planRaw) {
		t.Fatal("partial resume changed the first grant or fixed plan")
	}
	newInfo, err := os.Lstat(firstPath)
	if err != nil || !os.SameFile(firstInfo, newInfo) {
		t.Fatalf("resume replaced existing exact grant inode: %v", err)
	}
	releasePlanIndependentCheckGrants(t, f, "auth", proof, marker)
	// The original trusted-operator API keeps exact retry and no-replace rules.
	sum := sha256.Sum256(proof)
	if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(f.roots[f.nodes[0]], f.nodes[0], "auth", f.completion, hex.EncodeToString(sum[:]), f.at); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(f.roots[f.nodes[0]], f.nodes[0], "auth", f.completion, hex.EncodeToString(sum[:]), f.at.Add(time.Second)); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("old publisher timestamp replacement became allowed: %v", err)
	}
}

func TestFirstStartServingReleaseIndependentBarriersFailClosed(t *testing.T) {
	for _, stage := range []string{"plan-file", "plan-dir", "grant-dir", "complete-dir"} {
		t.Run(stage, func(t *testing.T) {
			f := newReleasePlanIndependentFixture(t, "meta")
			releasePlanIndependentPrepare(t, f, "meta")
			planRaw := bytes.Clone(mustRead(t, f.planPath))
			io := defaultFirstStartServingReleaseIO()
			realSyncFile, realSyncDir := io.SyncFile, io.SyncDir
			injected := errors.New("injected " + stage + " Sync failure")
			failed := false
			io.SyncFile = func(fd *os.File) error {
				if stage == "plan-file" && fd.Name() == f.planPath && !failed {
					failed = true
					return injected
				}
				return realSyncFile(fd)
			}
			io.SyncDir = func(path string) error {
				shouldFail := stage == "plan-dir" && path == filepath.Dir(f.planPath)
				if stage == "grant-dir" {
					shouldFail = path == f.roots[f.nodes[0]]
				}
				if stage == "complete-dir" && path == filepath.Dir(f.planPath) {
					_, statErr := os.Lstat(f.planPath + ".complete")
					shouldFail = statErr == nil
				}
				if shouldFail && !failed {
					failed = true
					return injected
				}
				return realSyncDir(path)
			}
			result, err := resumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots, io)
			if !errors.Is(err, injected) || !failed || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) {
				t.Fatalf("Sync boundary not exercised: err=%v failed=%v result=%+v", err, failed, result)
			}
			if stage == "plan-file" || stage == "plan-dir" {
				releasePlanIndependentNoGrants(t, f)
			}
			if stage == "grant-dir" {
				for _, node := range f.nodes[1:] {
					releasePlanIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
				}
			}
			if stage != "complete-dir" {
				releasePlanIndependentAbsent(t, f.planPath+".complete")
			}
			before := make(map[string][]byte)
			for _, node := range f.nodes {
				path := HashiCorpFirstStartServingAuthorizationPath(f.roots[node])
				if raw, readErr := os.ReadFile(path); readErr == nil {
					before[node] = bytes.Clone(raw)
				} else if !errors.Is(readErr, os.ErrNotExist) {
					t.Fatal(readErr)
				}
			}
			var completeBefore []byte
			if stage == "complete-dir" {
				completeBefore = bytes.Clone(mustRead(t, f.planPath+".complete"))
			}
			// Use real public I/O on retry. Every visible exact grant/completion must
			// remain identical; a failed Sync is not converted into a prior success.
			if _, err := ResumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(mustRead(t, f.planPath), planRaw) {
				t.Fatal("Sync retry replaced the immutable plan")
			}
			for node, raw := range before {
				if !bytes.Equal(mustRead(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node])), raw) {
					t.Fatal("Sync retry changed existing grant bytes")
				}
			}
			if completeBefore != nil && !bytes.Equal(mustRead(t, f.planPath+".complete"), completeBefore) {
				t.Fatal("Sync retry replaced completion bytes")
			}
		})
	}
}

func TestFirstStartServingReleaseIndependentAllMemberPreflight(t *testing.T) {
	for _, phase := range []string{"prepare", "resume"} {
		t.Run(phase, func(t *testing.T) {
			f := newReleasePlanIndependentFixture(t, "auth")
			if phase == "resume" {
				releasePlanIndependentPrepare(t, f, "auth")
			}
			last := f.nodes[len(f.nodes)-1]
			path := HashiCorpFirstStartServingAuthorizationPath(f.roots[last])
			if err := PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(f.roots[last], last, "auth", f.completion, strings.Repeat("e", 64), f.at); err != nil {
				t.Fatal(err)
			}
			conflictRaw := bytes.Clone(mustRead(t, path))
			if phase == "prepare" {
				plan, err := PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(context.Background(), f.planPath, f.roots, "auth", f.completion, f.proof, f.at)
				if err == nil || !reflect.DeepEqual(plan, HashiCorpFirstStartServingReleasePlan{}) {
					t.Fatalf("prepare accepted pre-existing conflicting member: %v", err)
				}
				releasePlanIndependentAbsent(t, f.planPath)
			} else {
				io := defaultFirstStartServingReleaseIO()
				calls := 0
				io.PublishGrant = func(string, []byte) error {
					calls++
					return errors.New("must not publish after a known all-member preflight conflict")
				}
				result, err := resumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots, io)
				if err == nil || calls != 0 || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) {
					t.Fatalf("resume did not preflight complete set: err=%v calls=%d", err, calls)
				}
			}
			if !bytes.Equal(mustRead(t, path), conflictRaw) {
				t.Fatal("conflicting member grant overwritten")
			}
			for _, node := range f.nodes[:len(f.nodes)-1] {
				releasePlanIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
			}
			releasePlanIndependentAbsent(t, f.planPath+".complete")
		})
	}
}

func TestFirstStartServingReleaseIndependentMapPathTamperAndCancel(t *testing.T) {
	for _, kind := range []string{"missing-root", "extra-root", "swapped-roots", "duplicate-root", "symlink-root", "plan-final-symlink", "plan-parent-symlink", "plan-inside-root", "plan-noncanonical", "complete-conflict", "leaf-drift", "canceled-prepare", "canceled-resume", "cancel-after-first-grant"} {
		t.Run(kind, func(t *testing.T) {
			f := newReleasePlanIndependentFixture(t, "meta")
			if kind == "plan-inside-root" || kind == "plan-parent-symlink" || kind == "canceled-prepare" {
				ctx := context.Background()
				if kind == "plan-inside-root" {
					f.planPath = filepath.Join(f.roots[f.nodes[0]], "release-plan.json")
				}
				if kind == "plan-parent-symlink" {
					link := filepath.Join(t.TempDir(), "redirect")
					if err := os.Symlink(t.TempDir(), link); err != nil {
						t.Fatal(err)
					}
					f.planPath = filepath.Join(link, "release-plan.json")
				}
				if kind == "canceled-prepare" {
					var cancel context.CancelFunc
					ctx, cancel = context.WithCancel(ctx)
					cancel()
				}
				plan, err := PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(ctx, f.planPath, f.roots, "meta", f.completion, f.proof, f.at)
				if err == nil || !reflect.DeepEqual(plan, HashiCorpFirstStartServingReleasePlan{}) {
					t.Fatalf("unsafe prepare accepted: %v", err)
				}
				releasePlanIndependentNoGrants(t, f)
				releasePlanIndependentAbsent(t, f.planPath)
				return
			}
			releasePlanIndependentPrepare(t, f, "meta")
			planRaw := bytes.Clone(mustRead(t, f.planPath))
			roots := releasePlanIndependentMap(f.roots)
			ctx := context.Background()
			switch kind {
			case "missing-root":
				delete(roots, f.nodes[0])
			case "extra-root":
				roots["foreign-node"] = t.TempDir()
			case "swapped-roots":
				roots[f.nodes[0]], roots[f.nodes[1]] = roots[f.nodes[1]], roots[f.nodes[0]]
			case "duplicate-root":
				roots[f.nodes[1]] = roots[f.nodes[0]]
			case "symlink-root":
				link := filepath.Join(t.TempDir(), "redirect")
				if err := os.Symlink(f.roots[f.nodes[0]], link); err != nil {
					t.Fatal(err)
				}
				roots[f.nodes[0]] = link
			case "plan-final-symlink":
				outside := filepath.Join(t.TempDir(), "original-plan.json")
				if err := os.Rename(f.planPath, outside); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, f.planPath); err != nil {
					t.Fatal(err)
				}
			case "plan-noncanonical":
				if err := os.WriteFile(f.planPath, append(bytes.Clone(planRaw), '\n'), 0600); err != nil {
					t.Fatal(err)
				}
			case "complete-conflict":
				if err := os.WriteFile(f.planPath+".complete", []byte(`{}`), 0600); err != nil {
					t.Fatal(err)
				}
			case "leaf-drift":
				leafPath := HashiCorpFirstStartServingHoldPath(f.roots[f.nodes[len(f.nodes)-1]])
				leaf, err := LoadHashiCorpFirstStartServingHold(leafPath)
				if err != nil {
					t.Fatal(err)
				}
				leaf.RestoreSidecarSHA256 = strings.Repeat("f", 64)
				if err := os.WriteFile(leafPath, mustJSON(t, leaf), 0600); err != nil {
					t.Fatal(err)
				}
			case "canceled-resume":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "cancel-after-first-grant":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				io := defaultFirstStartServingReleaseIO()
				realPublish := io.PublishGrant
				calls := 0
				io.PublishGrant = func(path string, raw []byte) error {
					calls++
					if err := realPublish(path, raw); err != nil {
						return err
					}
					if calls == 1 {
						cancel()
					}
					return nil
				}
				result, err := resumeHashiCorpFirstStartServingRelease(ctx, f.planPath, roots, io)
				if !errors.Is(err, context.Canceled) || calls != 1 || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) {
					t.Fatalf("post-grant cancellation was not partial/zero: err=%v calls=%d", err, calls)
				}
				for _, node := range f.nodes[1:] {
					releasePlanIndependentAbsent(t, HashiCorpFirstStartServingAuthorizationPath(f.roots[node]))
				}
				releasePlanIndependentAbsent(t, f.planPath+".complete")
				if _, err := ResumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots); err != nil {
					t.Fatal(err)
				}
				return
			default:
				t.Fatal(fmt.Sprintf("unknown test case %s", kind))
			}
			result, err := ResumeHashiCorpFirstStartServingRelease(ctx, f.planPath, roots)
			if err == nil || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) {
				t.Fatalf("invalid resume accepted: kind=%s err=%v", kind, err)
			}
			if kind == "canceled-resume" && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation cause lost: %v", err)
			}
			releasePlanIndependentNoGrants(t, f)
			if kind == "complete-conflict" {
				if !bytes.Equal(mustRead(t, f.planPath+".complete"), []byte(`{}`)) {
					t.Fatal("conflicting completion overwritten")
				}
			} else {
				releasePlanIndependentAbsent(t, f.planPath+".complete")
			}
		})
	}
}

func TestFirstStartServingReleaseIndependentPlanSchemaBindings(t *testing.T) {
	for _, kind := range []string{"version", "phase", "proof-sha", "authorization-sha", "authorization-canonical", "completion", "member-order", "self-sha"} {
		t.Run(kind, func(t *testing.T) {
			f := newReleasePlanIndependentFixture(t, "meta")
			original := releasePlanIndependentPrepare(t, f, "meta")
			// Typed decode preserves the canonical field order. Recompute the outer
			// self hash for inner mutations, so a stale outer digest cannot hide a
			// missing semantic/nested-schema check.
			var changed HashiCorpFirstStartServingReleasePlan
			if err := json.Unmarshal(mustJSON(t, original), &changed); err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "version":
				changed.FormatVersion++
			case "phase":
				changed.Phase = "serving"
			case "proof-sha":
				changed.ProofSHA256 = strings.Repeat("f", 64)
			case "authorization-sha":
				changed.Members[0].AuthorizationSHA256 = strings.Repeat("f", 64)
			case "authorization-canonical":
				changed.Members[0].AuthorizationBytes = append([]byte{' '}, changed.Members[0].AuthorizationBytes...)
				sum := sha256.Sum256(changed.Members[0].AuthorizationBytes)
				changed.Members[0].AuthorizationSHA256 = hex.EncodeToString(sum[:])
			case "completion":
				changed.Completion.ActivatedTerm++
			case "member-order":
				changed.Members[0], changed.Members[1] = changed.Members[1], changed.Members[0]
			case "self-sha":
			default:
				t.Fatal("unknown schema test case")
			}
			changed.SHA256 = ""
			sum := sha256.Sum256(mustJSON(t, changed))
			changed.SHA256 = hex.EncodeToString(sum[:])
			if kind == "self-sha" {
				changed.SHA256 = strings.Repeat("f", 64)
			}
			changedRaw := mustJSON(t, changed)
			if bytes.Equal(changedRaw, mustJSON(t, original)) {
				t.Fatal("schema mutation did not change canonical plan")
			}
			if err := os.WriteFile(f.planPath, changedRaw, 0600); err != nil {
				t.Fatal(err)
			}
			loaded, err := LoadHashiCorpFirstStartServingReleasePlan(f.planPath)
			if err == nil || !reflect.DeepEqual(loaded, HashiCorpFirstStartServingReleasePlan{}) {
				t.Fatalf("invalid canonical/nested plan accepted: kind=%s err=%v", kind, err)
			}
			result, err := ResumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots)
			if err == nil || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) {
				t.Fatalf("invalid plan resumed: kind=%s err=%v", kind, err)
			}
			releasePlanIndependentNoGrants(t, f)
			releasePlanIndependentAbsent(t, f.planPath+".complete")
		})
	}
}

// The sibling "a-" sorts between "a" and "a/b". An adjacent-only sorted
// comparison therefore misses the ancestor overlap. Move intact, distinct
// member roots so this exercises the public path contract with real bindings.
func releasePlanIndependentHiddenAncestorRoots(t *testing.T, f releasePlanIndependentFixture) releasePlanIndependentFixture {
	t.Helper()
	if len(f.nodes) != 3 {
		t.Fatal("hidden ancestor fixture requires exactly three target members")
	}
	base := t.TempDir()
	paths := []string{filepath.Join(base, "a"), filepath.Join(base, "a-"), filepath.Join(base, "a", "b")}
	f.roots = releasePlanIndependentMap(f.roots)
	for i, node := range f.nodes {
		previous := f.roots[node]
		if err := os.Rename(previous, paths[i]); err != nil {
			t.Fatal(err)
		}
		f.roots[node] = paths[i]
		if f.completion == previous {
			f.completion = paths[i]
		}
	}
	sorted := append([]string(nil), paths...)
	sort.Strings(sorted)
	if !reflect.DeepEqual(sorted, paths) {
		t.Fatal("sibling must separate ancestor and descendant in lexical order")
	}
	for _, node := range f.nodes {
		gate, err := NewHashiCorpFirstStartServingGate(f.roots[node], node, "meta")
		if err != nil {
			t.Fatalf("relocated member binding is invalid: %s: %v", node, err)
		}
		if err := gate.Check(context.Background()); !errors.Is(err, ErrFirstStartServingHeld) {
			t.Fatalf("relocated member must remain held: %s: %v", node, err)
		}
	}
	return f
}

func TestFirstStartServingReleaseIndependentRejectsHiddenAncestorRoots(t *testing.T) {
	t.Run("public-prepare", func(t *testing.T) {
		f := releasePlanIndependentHiddenAncestorRoots(t, newReleasePlanIndependentFixture(t, "meta"))
		plan, err := PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(context.Background(), f.planPath, f.roots, "meta", f.completion, f.proof, f.at)
		if !errors.Is(err, ErrMigrationMismatch) || !reflect.DeepEqual(plan, HashiCorpFirstStartServingReleasePlan{}) {
			t.Fatalf("public Prepare accepted hidden ancestor roots: err=%v plan=%+v", err, plan)
		}
		releasePlanIndependentAbsent(t, f.planPath)
		releasePlanIndependentAbsent(t, f.planPath+".complete")
		releasePlanIndependentNoGrants(t, f)
	})
	t.Run("self-hashed-plan", func(t *testing.T) {
		f := newReleasePlanIndependentFixture(t, "meta")
		plan := releasePlanIndependentPrepare(t, f, "meta")
		f = releasePlanIndependentHiddenAncestorRoots(t, f)
		for i := range plan.Members {
			plan.Members[i].Directory = f.roots[plan.Members[i].NodeID]
		}
		plan.CompletionDirectory = f.completion
		// Keep every nested authorization byte and digest unchanged, and
		// recompute the canonical outer digest so it cannot mask this check.
		plan.SHA256 = ""
		sum := sha256.Sum256(mustJSON(t, plan))
		plan.SHA256 = hex.EncodeToString(sum[:])
		raw := mustJSON(t, plan)
		if err := os.WriteFile(f.planPath, raw, 0600); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadHashiCorpFirstStartServingReleasePlan(f.planPath)
		if !errors.Is(err, ErrMigrationMismatch) || !reflect.DeepEqual(loaded, HashiCorpFirstStartServingReleasePlan{}) {
			t.Fatalf("self-hashed plan accepted hidden ancestor roots: err=%v plan=%+v", err, loaded)
		}
		result, err := ResumeHashiCorpFirstStartServingRelease(context.Background(), f.planPath, f.roots)
		if !errors.Is(err, ErrMigrationMismatch) || !reflect.DeepEqual(result, HashiCorpFirstStartServingReleaseResult{}) {
			t.Fatalf("hidden ancestor plan resumed: err=%v result=%+v", err, result)
		}
		if !bytes.Equal(mustRead(t, f.planPath), raw) {
			t.Fatal("rejected plan was modified")
		}
		releasePlanIndependentAbsent(t, f.planPath+".complete")
		releasePlanIndependentNoGrants(t, f)
	})
}
