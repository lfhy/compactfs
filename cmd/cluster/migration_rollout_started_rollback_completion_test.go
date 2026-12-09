package clusterruntime

import (
	"errors"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestBuildStartedRollbackTargetProofFromCompletionsIsOrderIndependent(t *testing.T) {
	_, intent := startedRollbackTestState()
	// The observed post-stop digest deliberately differs from the intent
	// baseline: a graceful Raft stop legitimately rewrites term/vote/log bytes
	// after the last served write, so the proof must publish what it observed.
	observed := strings.Repeat("7", 64)
	first := startedRollbackTargetCompletion(t, "member-a", strings.Repeat("a", 64), observed, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	second := startedRollbackTargetCompletion(t, "member-b", strings.Repeat("b", 64), observed, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 1, 0, 0, time.UTC))
	frontier := strings.Repeat("3", 64)
	proofAB, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", frontier, []MigrationStartedRollbackTargetCompletion{first, second})
	if err != nil {
		t.Fatal(err)
	}
	proofBA, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", frontier, []MigrationStartedRollbackTargetCompletion{second, first})
	if err != nil {
		t.Fatal(err)
	}
	if proofAB.Target == nil || proofBA.Target == nil {
		t.Fatal("target proof payload is missing")
	}
	if proofAB.Target.PostStopInventorySHA256 != proofBA.Target.PostStopInventorySHA256 {
		t.Fatalf("aggregate inventory changed with input order: %q != %q", proofAB.Target.PostStopInventorySHA256, proofBA.Target.PostStopInventorySHA256)
	}
	if proofAB.Target.PostStopInventorySHA256 != observed {
		t.Fatalf("proof post-stop inventory %q differs from the observed completions %q", proofAB.Target.PostStopInventorySHA256, observed)
	}
	if proofAB.Target.PostStopInventorySHA256 == intent.TargetStateDigest {
		t.Fatal("proof post-stop inventory was replaced by the intent baseline")
	}
	if proofAB.Target.MemberSetSHA256 != proofBA.Target.MemberSetSHA256 {
		t.Fatalf("member set changed with input order: %q != %q", proofAB.Target.MemberSetSHA256, proofBA.Target.MemberSetSHA256)
	}
	if len(proofAB.Target.Members) != 2 || proofAB.Target.Members[0].MemberID != "member-a" || proofAB.Target.Members[1].MemberID != "member-b" {
		t.Fatalf("members were not canonically sorted: %+v", proofAB.Target.Members)
	}
	if proofAB.Target.AcceptedWrites != 0 || proofAB.Target.Serving || !proofAB.Target.Stopped {
		t.Fatalf("completion adapter emitted unsafe target state: %+v", proofAB.Target)
	}
	if _, err := EncodeMigrationStartedRollbackProof(proofAB); err != nil {
		t.Fatalf("adapter proof does not encode: %v", err)
	}
}

func TestBuildStartedRollbackTargetProofFromCompletionsRejectsStableProjectionDrift(t *testing.T) {
	_, intent := startedRollbackTestState()
	inventory := strings.Repeat("7", 64)
	first := startedRollbackTargetCompletion(t, "member-a", strings.Repeat("a", 64), inventory, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	drifted := startedRollbackTargetCompletion(t, "member-b", strings.Repeat("b", 64), inventory, strings.Repeat("9", 64), time.Date(2026, 12, 6, 10, 1, 0, 0, time.UTC))
	frontier := strings.Repeat("3", 64)
	if _, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", frontier, []MigrationStartedRollbackTargetCompletion{first, drifted}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("member stable-projection drift accepted: %v", err)
	}
	if _, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", frontier, []MigrationStartedRollbackTargetCompletion{first}); err != nil {
		t.Fatalf("matching stable projection rejected: %v", err)
	}
	legacyIntent := intent
	legacyIntent.ProtocolVersion = startedRollbackIntentVersionV1
	legacyIntent.TargetStableStateDigest = ""
	if _, err := BuildMigrationStartedRollbackTargetProofFromCompletions(legacyIntent, "target-a", frontier, []MigrationStartedRollbackTargetCompletion{first}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("version 1 intent without stable projection accepted: %v", err)
	}
}

func TestBuildStartedRollbackTargetProofFromCompletionsRejectsIncompleteEvidence(t *testing.T) {
	_, intent := startedRollbackTestState()
	valid := startedRollbackTargetCompletion(t, "member-a", strings.Repeat("a", 64), intent.TargetStateDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	other := startedRollbackTargetCompletion(t, "member-b", strings.Repeat("b", 64), intent.TargetStateDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 1, 0, 0, time.UTC))
	frontier := strings.Repeat("3", 64)
	tests := map[string]func([]MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion{
		"empty": func([]MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			return nil
		},
		"missing inventory": func(got []MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			got[0].Completion.TargetStateInventorySHA256 = ""
			return got
		},
		"missing stable projection": func(got []MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			got[0].Completion.TargetStateStableSHA256 = ""
			return got
		},
		"divergent member inventory": func(got []MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			got[1].Completion.TargetStateInventorySHA256 = strings.Repeat("9", 64)
			return got
		},
		"member mismatch": func(got []MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			got[0].MemberID = "member-z"
			return got
		},
		"stop intent mismatch": func(got []MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			got[0].StopIntentSHA256 = strings.Repeat("c", 64)
			return got
		},
		"duplicate member": func(got []MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			got[1].MemberID = got[0].MemberID
			got[1].Completion.MemberID = got[0].MemberID
			got[1].Completion.StopIntentSHA256 = got[0].StopIntentSHA256
			return got
		},
		"invalid completion": func(got []MigrationStartedRollbackTargetCompletion) []MigrationStartedRollbackTargetCompletion {
			got[0].Completion.FinishedAt = "not-a-timestamp"
			return got
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			input := []MigrationStartedRollbackTargetCompletion{valid, other}
			if name == "empty" {
				input = nil
			} else {
				copyInput := append([]MigrationStartedRollbackTargetCompletion(nil), input...)
				input = mutate(copyInput)
			}
			if _, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", frontier, input); err == nil {
				t.Fatal("incomplete completion evidence was accepted")
			}
		})
	}
}

func startedRollbackTargetCompletion(t *testing.T, memberID, stopIntentSHA256, inventorySHA256, stableSHA256 string, acceptedAt time.Time) MigrationStartedRollbackTargetCompletion {
	t.Helper()
	path := "/srv/compactfs-xfs/disk4/migration-started-rollback-adapter/" + memberID + "/intent.json"
	request, err := cm.NewHashiCorpTargetStopRequest(path, stopIntentSHA256, memberID, "supervisor-"+memberID)
	if err != nil {
		t.Fatal(err)
	}
	accepted := cm.HashiCorpTargetStopAccepted{
		Format: "compactfs-hashicorp-target-stop-accepted", FormatVersion: 1, Phase: "accepted",
		IntentPath: path, IntentSHA256: stopIntentSHA256, MemberID: memberID, CallerID: "supervisor-" + memberID,
		AcceptedAt: acceptedAt.UTC().Format(time.RFC3339),
	}
	completion, err := cm.BuildHashiCorpTargetStopCompletionFromAcceptedWithDigests(request, accepted, 0, acceptedAt.Add(time.Minute), cm.HashiCorpTargetStateDigests{
		InventorySHA256: inventorySHA256, StableSHA256: stableSHA256,
	})
	if err != nil {
		t.Fatal(err)
	}
	return MigrationStartedRollbackTargetCompletion{MemberID: memberID, Identity: memberID + "-incarnation", StopIntentSHA256: stopIntentSHA256, Completion: completion}
}

func TestBuildStartedRollbackTargetProofFromCompletionsRejectsInvalidArguments(t *testing.T) {
	_, intent := startedRollbackTestState()
	completion := startedRollbackTargetCompletion(t, "member-a", strings.Repeat("a", 64), strings.Repeat("1", 64), startedRollbackTestStableDigest, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	for name, pair := range map[string][2]string{
		"target identity": [2]string{"", strings.Repeat("3", 64)},
		"frontier":        [2]string{"target-a", strings.Repeat("Z", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			target, frontier := pair[0], pair[1]
			if _, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, target, frontier, []MigrationStartedRollbackTargetCompletion{completion}); err == nil {
				t.Fatal("invalid adapter argument was accepted")
			} else if !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("error=%v does not preserve proof classification", err)
			}
		})
	}
}
