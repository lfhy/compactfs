package authority

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestAdminServingDrainHandlerRequiresAdminStrictJSONAndExactEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	a := openAdminDeletionFenceAuthority(t)
	drain := testServingDrain(a.Status().NodeID, "abcdef0123456789abcdef0123456789", 1)
	begin := func(context.Context) (ServingDrain, error) {
		command := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
			Operation: servingDrainCommandBegin, Drain: &drain}
		if err := applyTestServingDrain(t, a, command, a.Status().Last+1); err != nil {
			return ServingDrain{}, err
		}
		return drain, nil
	}
	handler := AdminServingDrainHandler(a, begin)
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	writer := cluster.Principal{ID: "writer", Roles: []string{"client"}}

	if _, err := handler(ctx, writer, MethodServingDrainStatus, json.RawMessage(`{}`)); err == nil {
		t.Fatal("non-admin drain status was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodePermissionDenied)
	}
	if _, err := handler(ctx, admin, MethodServingDrainStatus, json.RawMessage(`{"extra":1}`)); err == nil {
		t.Fatal("non-empty drain status was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeInvalidArgument)
	}
	if _, err := handler(ctx, admin, MethodServingDrainBegin, json.RawMessage(`{"node_id":"forge"}`)); err == nil {
		t.Fatal("non-empty drain begin was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeInvalidArgument)
	}

	value, err := handler(ctx, admin, MethodServingDrainStatus, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	status := value.(ServingDrainAdminResult)
	if len(status.Drains) != 0 || status.Drain != nil {
		t.Fatalf("status before begin=%+v", status)
	}

	value, err = handler(ctx, admin, MethodServingDrainBegin, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	begun := value.(ServingDrainAdminResult)
	if begun.Drain == nil || !reflect.DeepEqual(*begun.Drain, drain) || len(begun.Drains) != 1 || !reflect.DeepEqual(begun.Drains[0], drain) {
		t.Fatalf("begin result=%+v", begun)
	}
	current, ok := a.ServingDrain(a.Status().NodeID)
	if !ok || !reflect.DeepEqual(current, drain) {
		t.Fatalf("begin did not publish exact drain: %+v ok=%t", current, ok)
	}

	// A retry of begin returns the already-applied owner record through the
	// injected callback and is mapped to conflict rather than generating a
	// second epoch or a new quiesce proof.
	repeated := func(context.Context) (ServingDrain, error) {
		existing, _ := a.ServingDrain(a.Status().NodeID)
		return existing, ErrServingDrained
	}
	value, err = AdminServingDrainHandler(a, repeated)(ctx, admin, MethodServingDrainBegin, json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("repeated begin was accepted without conflict")
	}
	adminDeletionFenceCode(t, err, cluster.CodeConflict)
	if retry := value.(ServingDrainAdminResult); retry.Drain != nil {
		t.Fatalf("conflicted begin fabricated a drain response: %+v", retry)
	}

	for _, raw := range []string{
		`{}`,
		`{"node_id":"` + drain.NodeID + `","id":"` + drain.ID + `"}`,
		`{"node_id":"other","id":"` + drain.ID + `","epoch":1}`,
		`{"node_id":"` + drain.NodeID + `","id":"0123456789abcdef0123456789abcdef","epoch":1}`,
		`{"node_id":"` + drain.NodeID + `","id":"` + drain.ID + `","epoch":2}`,
	} {
		if _, err := handler(ctx, admin, MethodServingDrainEnd, json.RawMessage(raw)); err == nil {
			t.Fatalf("end accepted mismatched request %s", raw)
		}
	}
	if current, ok := a.ServingDrain(a.Status().NodeID); !ok || !reflect.DeepEqual(current, drain) {
		t.Fatalf("mismatched end changed the drain: %+v ok=%t", current, ok)
	}

	exact, _ := json.Marshal(ServingDrainEndRequest{NodeID: drain.NodeID, ID: drain.ID, Epoch: drain.Epoch})
	value, err = handler(ctx, admin, MethodServingDrainEnd, exact)
	if err != nil {
		t.Fatal(err)
	}
	ended := value.(ServingDrainAdminResult)
	if len(ended.Drains) != 0 {
		t.Fatalf("exact end left active drains: %+v", ended)
	}
	if _, ok := a.ServingDrain(drain.NodeID); ok {
		t.Fatal("exact end did not clear the applied drain")
	}
	// Repeating the exact end is an idempotent acknowledgement.
	if _, err := handler(ctx, admin, MethodServingDrainEnd, exact); err != nil {
		t.Fatalf("idempotent exact end: %v", err)
	}
}

func TestAdminServingDrainHandlerFailsClosedWithoutOwnerOrAuthority(t *testing.T) {
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	handler := AdminServingDrainHandler(nil, nil)
	if _, err := handler(t.Context(), admin, MethodServingDrainBegin, json.RawMessage(`{}`)); err == nil {
		t.Fatal("begin without owner barrier was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeUnavailable)
	}
	if _, err := handler(t.Context(), admin, MethodServingDrainEnd,
		json.RawMessage(`{"node_id":"meta-1","id":"0123456789abcdef0123456789abcdef","epoch":1}`)); err == nil {
		t.Fatal("end without an Authority was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeUnavailable)
	}
	// Status is also unavailable rather than returning an empty fabricated set.
	if _, err := handler(t.Context(), admin, MethodServingDrainStatus, json.RawMessage(`{}`)); err == nil {
		t.Fatal("status without an Authority was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeUnavailable)
	}

	a := openAdminDeletionFenceAuthority(t)
	drain := testServingDrain("other", "abcdef0123456789abcdef0123456789", 1)
	beginErr := errors.New("owner barrier failed")
	handler = AdminServingDrainHandler(a, func(context.Context) (ServingDrain, error) {
		return ServingDrain{}, beginErr
	})
	if value, err := handler(t.Context(), admin, MethodServingDrainBegin, json.RawMessage(`{}`)); err == nil {
		t.Fatal("begin with failed owner barrier was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeInternal)
		if result := value.(ServingDrainAdminResult); result.Drain != nil {
			t.Fatalf("failed begin returned %+v", result)
		}
	}
	if err := applyTestServingDrain(t, a, servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &drain}, a.Status().Last+1); err != nil {
		t.Fatal(err)
	}
	value, err := handler(t.Context(), admin, MethodServingDrainStatus, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if result := value.(ServingDrainAdminResult); len(result.Drains) != 1 || !reflect.DeepEqual(result.Drains[0], drain) {
		t.Fatalf("status omitted independent drain: %+v", result)
	}
}
