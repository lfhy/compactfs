package authority

import (
	"context"
	"errors"
	"os"
	"testing"
)

func TestFirstStartServingReleaseMemberCheckStopsBeforeNextGrant(t *testing.T) {
	f := newReleasePlanIndependentFixture(t, "meta")
	plan, err := PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(context.Background(), f.planPath, f.roots, "meta", f.completion, f.proof, f.at)
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("source fence changed")
	checks := 0
	result, err := ResumeHashiCorpFirstStartServingReleaseWithMemberCheck(context.Background(), f.planPath, f.roots, func(context.Context, HashiCorpFirstStartServingReleasePlan, HashiCorpFirstStartServingReleaseMember) error {
		checks++
		if checks == 2 {
			return failure
		}
		return nil
	})
	if !errors.Is(err, failure) || result != (HashiCorpFirstStartServingReleaseResult{}) || checks != 2 {
		t.Fatalf("member check did not stop before second grant: result=%+v checks=%d err=%v", result, checks, err)
	}
	if _, err := os.Lstat(HashiCorpFirstStartServingReleaseCompletePath(f.planPath)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial member check published completion marker: %v", err)
	}
	first := HashiCorpFirstStartServingAuthorizationPath(f.roots[plan.Members[0].NodeID])
	if _, err := os.Lstat(first); err != nil {
		t.Fatalf("first member grant was not retained: %v", err)
	}
	second := HashiCorpFirstStartServingAuthorizationPath(f.roots[plan.Members[1].NodeID])
	if _, err := os.Lstat(second); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("second member grant was published after fence check failure: %v", err)
	}
}
