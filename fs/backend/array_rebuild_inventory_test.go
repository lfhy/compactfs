package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// TestArrayRebuildFailsClosedWhenStripeGroupHasNoEnumerableMember covers the
// inventory boundary that a two-member fault can create: the replacement
// member is empty and the only surviving member of its raid10 stripe group is
// unreadable. Its keys exist only in that group, so a scan that silently skips
// the group would shrink Total, publish complete and permanently skip those
// objects. The rebuild must instead persist failed with a resumable sidecar,
// then converge after the missing member returns.
func TestArrayRebuildFailsClosedWhenStripeGroupHasNoEnumerableMember(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid10", 6, 0, 0, 0)
	seeded := make(map[string][]byte)
	group0 := 0
	for i := 0; i < 18; i++ {
		key := fmt.Sprintf("chunks/inventory-group-%02d", i)
		payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 9}[i%4])
		if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
		seeded[key] = payload
		if containsMembers(a.members(key), 0, 1) {
			group0++
		}
	}
	if group0 == 0 {
		t.Fatal("fixture has no object in the raid10 group that will be lost")
	}
	// Member 0 is an empty replacement; member 1 is its only surviving
	// sibling. Together they make the whole stripe group unavailable to the
	// inventory even though four other members remain healthy.
	faults[0].Memory = NewMemory()
	faults[1].down.Store(true)
	stateDirectory := filepath.Join(t.TempDir(), "rebuild-state")
	status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
	if err == nil || !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("inventory with a whole unreadable stripe group err=%v status=%+v", err, status)
	}
	if status.State != arrayRebuildFailed || status.Failed != 1 || !strings.Contains(status.LastError, "stripe group") {
		t.Fatalf("inventory failure was not persisted fail closed: %+v", status)
	}
	durable, err := a.ReadRebuildStatus(ArrayRebuildOptions{StateDirectory: stateDirectory})
	if err != nil {
		t.Fatal(err)
	}
	if durable.State != arrayRebuildFailed || durable.Failed != 1 || durable.LastError != status.LastError {
		t.Fatalf("durable inventory failure differs: %+v want %+v", durable, status)
	}

	faults[1].down.Store(false)
	status, err = a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
	if err != nil {
		t.Fatalf("resume after restoring the group member: %v status=%+v", err, status)
	}
	if status.State != arrayRebuildComplete || status.Failed != 0 || status.Processed != len(seeded) {
		t.Fatalf("resumed rebuild did not converge: %+v", status)
	}
	for key, payload := range seeded {
		if got := readArray(t, a, key); !bytes.Equal(got, payload) {
			t.Fatalf("post-convergence readback %s differs", key)
		}
		verifyArrayRebuildParts(t, a, key)
	}
}

func containsMembers(indices []int, want ...int) bool {
	if len(indices) != len(want) {
		return false
	}
	for _, candidate := range want {
		found := false
		for _, index := range indices {
			if index == candidate {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
