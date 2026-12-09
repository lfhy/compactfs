package clusterruntime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestBuildStartedRollbackTargetProofFromCompletionFilesLoadsCanonicalMarkers(t *testing.T) {
	_, intent := startedRollbackTestState()
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-started-rollback-completions-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	first, firstPath := publishStartedRollbackBoundCompletion(t, root, "member-a", intent.TargetStateDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	second, secondPath := publishStartedRollbackBoundCompletion(t, root, "member-b", intent.TargetStateDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 1, 0, 0, time.UTC))
	files := []MigrationStartedRollbackTargetCompletionFile{
		{Directory: secondPath, MemberID: second.MemberID, Identity: second.Identity, StopIntentSHA256: second.StopIntentSHA256, IntentPath: second.Completion.IntentPath},
		{Directory: firstPath, MemberID: first.MemberID, Identity: first.Identity, StopIntentSHA256: first.StopIntentSHA256, IntentPath: first.Completion.IntentPath},
	}
	proof, err := BuildMigrationStartedRollbackTargetProofFromCompletionFiles(intent, "target-a", strings.Repeat("3", 64), files)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Target == nil || len(proof.Target.Members) != 2 || proof.Target.Members[0].MemberID != "member-a" || proof.Target.Members[1].MemberID != "member-b" {
		t.Fatalf("loaded target proof members=%+v", proof.Target)
	}
	if _, err := EncodeMigrationStartedRollbackProof(proof); err != nil {
		t.Fatalf("loaded proof encode: %v", err)
	}
}

func TestLoadMigrationStartedRollbackTargetCompletionsRejectsMissingOrUnsafeMarkers(t *testing.T) {
	_, intent := startedRollbackTestState()
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-started-rollback-completions-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	valid, validDirectory := publishStartedRollbackBoundCompletion(t, root, "member-a", strings.Repeat("1", 64), startedRollbackTestStableDigest, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	missingDirectory := filepath.Join(root, "missing")
	linkDirectory := filepath.Join(root, "link")
	if err := os.Symlink(validDirectory, linkDirectory); err != nil {
		t.Fatal(err)
	}
	tests := map[string][]MigrationStartedRollbackTargetCompletionFile{
		"empty":         nil,
		"missing":       {{Directory: missingDirectory, MemberID: valid.MemberID, Identity: valid.Identity, StopIntentSHA256: valid.StopIntentSHA256}},
		"symlink":       {{Directory: linkDirectory, MemberID: valid.MemberID, Identity: valid.Identity, StopIntentSHA256: valid.StopIntentSHA256}},
		"binding":       {{Directory: validDirectory, MemberID: "member-b", Identity: valid.Identity, StopIntentSHA256: valid.StopIntentSHA256, IntentPath: valid.Completion.IntentPath}},
		"intent path":   {{Directory: validDirectory, MemberID: valid.MemberID, Identity: valid.Identity, StopIntentSHA256: valid.StopIntentSHA256, IntentPath: filepath.Join(root, "other-member", "hashicorp-target-stop-intent.json")}},
		"intent digest": {{Directory: validDirectory, MemberID: valid.MemberID, Identity: valid.Identity, StopIntentSHA256: strings.Repeat("c", 64), IntentPath: valid.Completion.IntentPath}},
		"identity":      {{Directory: validDirectory, MemberID: valid.MemberID, Identity: "foreign-incarnation", StopIntentSHA256: valid.StopIntentSHA256, IntentPath: valid.Completion.IntentPath}},
	}
	for name, files := range tests {
		t.Run(name, func(t *testing.T) {
			if name == "binding" || name == "intent path" || name == "intent digest" || name == "identity" {
				if _, err := BuildMigrationStartedRollbackTargetProofFromCompletionFiles(intent, "target-a", strings.Repeat("3", 64), files); err == nil {
					t.Fatal("marker binding mismatch was accepted")
				} else if !errors.Is(err, ErrMigrationRolloutProof) {
					t.Fatalf("error=%v does not preserve proof classification", err)
				}
				return
			}
			if _, err := LoadMigrationStartedRollbackTargetCompletions(files); err == nil {
				t.Fatal("unsafe or missing completion marker was accepted")
			} else if !errors.Is(err, ErrMigrationRolloutProof) && name != "empty" {
				t.Fatalf("error=%v does not preserve proof classification", err)
			}
		})
	}
}

func TestLoadMigrationStartedRollbackTargetCompletionsForManifestBindsExactMembers(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	target, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-started-rollback-manifest-completions-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	completionDirectories := make(map[string]string, len(target.Members))
	intentDirectories := make(map[string]string, len(target.Members))
	for i, member := range target.Members {
		completion, completionDirectory, intentDirectory := publishManifestBoundCompletion(t, root, target, member.NodeID, strings.Repeat(fmt.Sprintf("%x", i+1), 64)[:64], startedRollbackTestStableDigest, time.Date(2026, 12, 6, 13, i, 0, 0, time.UTC))
		if completion.MemberID != member.NodeID {
			t.Fatalf("completion member=%q want=%q", completion.MemberID, member.NodeID)
		}
		completionDirectories[member.NodeID] = completionDirectory
		intentDirectories[member.NodeID] = intentDirectory
	}
	completions, err := LoadMigrationStartedRollbackTargetCompletionsForManifest(target, completionDirectories, intentDirectories)
	if err != nil {
		t.Fatal(err)
	}
	if len(completions) != len(target.Members) {
		t.Fatalf("completion count=%d want=%d", len(completions), len(target.Members))
	}
	for i, member := range target.Members {
		if completions[i].MemberID != member.NodeID || completions[i].Identity != member.Incarnation {
			t.Fatalf("completion[%d]=%+v target=%+v", i, completions[i], member)
		}
	}

	missing := make(map[string]string, len(completionDirectories)-1)
	for memberID, directory := range completionDirectories {
		if memberID != target.Members[0].NodeID {
			missing[memberID] = directory
		}
	}
	if _, err := LoadMigrationStartedRollbackTargetCompletionsForManifest(target, missing, intentDirectories); err == nil {
		t.Fatal("missing completion member was accepted")
	}
	extra := make(map[string]string, len(completionDirectories)+1)
	for memberID, directory := range completionDirectories {
		extra[memberID] = directory
	}
	extra["foreign"] = completionDirectories[target.Members[0].NodeID]
	if _, err := LoadMigrationStartedRollbackTargetCompletionsForManifest(target, extra, intentDirectories); err == nil {
		t.Fatal("extra completion member was accepted")
	}
	swapped := make(map[string]string, len(intentDirectories))
	for memberID, directory := range intentDirectories {
		swapped[memberID] = directory
	}
	swapped[target.Members[0].NodeID], swapped[target.Members[1].NodeID] = swapped[target.Members[1].NodeID], swapped[target.Members[0].NodeID]
	if _, err := LoadMigrationStartedRollbackTargetCompletionsForManifest(target, completionDirectories, swapped); err == nil {
		t.Fatal("swapped intent directories were accepted")
	}
}

func publishStartedRollbackCompletion(t *testing.T, root string, completion cm.HashiCorpTargetStopCompletion) string {
	t.Helper()
	directory := filepath.Join(root, completion.MemberID)
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStopCompletion(directory, completion); err != nil {
		t.Fatal(err)
	}
	return directory
}

func publishStartedRollbackBoundCompletion(t *testing.T, root, memberID, inventorySHA256, stableSHA256 string, acceptedAt time.Time) (MigrationStartedRollbackTargetCompletion, string) {
	t.Helper()
	sourceDir := filepath.Join(root, "source-"+memberID)
	a, err := cm.Open(cm.Config{Directory: sourceDir, ClusterID: "cluster-" + memberID, NodeID: "source-" + memberID, PeerNodeID: "peer-" + memberID, Incarnation: "incarnation-" + memberID, Epoch: 1, Role: cm.Leader, Weighted: true})
	if err != nil {
		t.Fatal(err)
	}
	if closeErr := a.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	authorityManifest, err := cm.PlanAuthorityMigrationTo(sourceDir, cm.EngineHashiCorpRaft, acceptedAt)
	if err != nil {
		t.Fatal(err)
	}
	target, err := cm.NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "group-"+memberID, 1, authorityManifest.Source.Epoch, []cm.HashiCorpTargetMember{{NodeID: memberID, Address: "127.0.0.1:19001", PeerNodeID: "raft:" + memberID, Incarnation: authorityManifest.Source.Incarnation, Epoch: authorityManifest.Source.Epoch, CertificateFingerprint: strings.Repeat("a", 64)}}, acceptedAt)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := cm.BuildHashiCorpTargetStopIntent(target, strings.Repeat("f", 32), strings.Repeat("e", 64), memberID, acceptedAt)
	if err != nil {
		t.Fatal(err)
	}
	intentDir := filepath.Join(root, "intent-"+memberID)
	if err := cm.PublishHashiCorpTargetStopIntent(intentDir, intent); err != nil {
		t.Fatal(err)
	}
	intentPath := cm.HashiCorpTargetStopIntentPath(intentDir)
	intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
	if err != nil {
		t.Fatal(err)
	}
	request, err := cm.NewHashiCorpTargetStopRequest(intentPath, intentSHA, memberID, "supervisor-"+memberID)
	if err != nil {
		t.Fatal(err)
	}
	accepted := cm.HashiCorpTargetStopAccepted{Format: "compactfs-hashicorp-target-stop-accepted", FormatVersion: 1, Phase: "accepted", IntentPath: intentPath, IntentSHA256: intentSHA, MemberID: memberID, CallerID: request.CallerID, AcceptedAt: acceptedAt.UTC().Format(time.RFC3339)}
	completion, err := cm.BuildHashiCorpTargetStopCompletionFromAcceptedWithDigests(request, accepted, 0, acceptedAt.Add(time.Minute), cm.HashiCorpTargetStateDigests{
		InventorySHA256: inventorySHA256, StableSHA256: stableSHA256,
	})
	if err != nil {
		t.Fatal(err)
	}
	completionDir := filepath.Join(root, "completion-"+memberID)
	if err := cm.PublishHashiCorpTargetStopCompletion(completionDir, completion); err != nil {
		t.Fatal(err)
	}
	return MigrationStartedRollbackTargetCompletion{MemberID: memberID, Identity: intent.Incarnation, StopIntentSHA256: intentSHA, Completion: completion}, completionDir
}

func publishManifestBoundCompletion(t *testing.T, root string, target cm.HashiCorpTargetManifest, memberID, inventorySHA256, stableSHA256 string, acceptedAt time.Time) (cm.HashiCorpTargetStopCompletion, string, string) {
	t.Helper()
	intentDirectory := filepath.Join(root, "intent-"+memberID)
	intent, err := cm.BuildHashiCorpTargetStopIntent(target, strings.Repeat("f", 32), strings.Repeat("e", 64), memberID, acceptedAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStopIntent(intentDirectory, intent); err != nil {
		t.Fatal(err)
	}
	intentPath := cm.HashiCorpTargetStopIntentPath(intentDirectory)
	intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
	if err != nil {
		t.Fatal(err)
	}
	request, err := cm.NewHashiCorpTargetStopRequest(intentPath, intentSHA, memberID, "supervisor-"+memberID)
	if err != nil {
		t.Fatal(err)
	}
	accepted := cm.HashiCorpTargetStopAccepted{Format: "compactfs-hashicorp-target-stop-accepted", FormatVersion: 1, Phase: "accepted", IntentPath: intentPath, IntentSHA256: intentSHA, MemberID: memberID, CallerID: request.CallerID, AcceptedAt: acceptedAt.UTC().Format(time.RFC3339)}
	completion, err := cm.BuildHashiCorpTargetStopCompletionFromAcceptedWithDigests(request, accepted, 0, acceptedAt.Add(time.Minute), cm.HashiCorpTargetStateDigests{
		InventorySHA256: inventorySHA256, StableSHA256: stableSHA256,
	})
	if err != nil {
		t.Fatal(err)
	}
	completionDirectory := filepath.Join(root, "completion-"+memberID)
	if err := cm.PublishHashiCorpTargetStopCompletion(completionDirectory, completion); err != nil {
		t.Fatal(err)
	}
	return completion, completionDirectory, intentDirectory
}
