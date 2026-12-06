package clusterruntime

import (
	"errors"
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
	first, firstPath := publishStartedRollbackBoundCompletion(t, root, "member-a", strings.Repeat("1", 64), time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	second, secondPath := publishStartedRollbackBoundCompletion(t, root, "member-b", strings.Repeat("2", 64), time.Date(2026, 12, 6, 10, 1, 0, 0, time.UTC))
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
	valid, validDirectory := publishStartedRollbackBoundCompletion(t, root, "member-a", strings.Repeat("1", 64), time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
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

func publishStartedRollbackBoundCompletion(t *testing.T, root, memberID, inventorySHA256 string, acceptedAt time.Time) (MigrationStartedRollbackTargetCompletion, string) {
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
	completion, err := cm.BuildHashiCorpTargetStopCompletionFromAccepted(request, accepted, 0, acceptedAt.Add(time.Minute), inventorySHA256)
	if err != nil {
		t.Fatal(err)
	}
	completionDir := filepath.Join(root, "completion-"+memberID)
	if err := cm.PublishHashiCorpTargetStopCompletion(completionDir, completion); err != nil {
		t.Fatal(err)
	}
	return MigrationStartedRollbackTargetCompletion{MemberID: memberID, Identity: intent.Incarnation, StopIntentSHA256: intentSHA, Completion: completion}, completionDir
}
