package meta

import (
	"context"
	"errors"
	"testing"
)

func TestCommitAdmissionContextIsOptionalAndReplaceable(t *testing.T) {
	ctx := context.Background()
	if _, ok := CommitAdmissionFrom(ctx); ok {
		t.Fatal("plain context carried an admission")
	}
	if WithCommitAdmission(ctx, nil) != ctx {
		t.Fatal("nil admission changed the context")
	}
	want := errors.New("stale lease")
	ctx = WithCommitAdmission(ctx, func(context.Context) error { return want })
	check, ok := CommitAdmissionFrom(ctx)
	if !ok || !errors.Is(check(context.Background()), want) {
		t.Fatal("admission did not round-trip")
	}
}
