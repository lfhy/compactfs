package clusterruntime

import (
	"context"
	"errors"
	"strings"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationOwnerDrainAdapterBindsScopeAndOperation(t *testing.T) {
	operation := cm.MigrationOperation{MigrationID: strings.Repeat("1", 32), Token: strings.Repeat("a", 64), FenceSHA256: strings.Repeat("b", 64)}
	entered, inside, exited := false, false, false
	adapter := MigrationOwnerDrainAdapter{Quiesce: func(ctx context.Context, callback func() error) error {
		if ctx == nil {
			t.Fatal("quiesce received nil context")
		}
		entered = true
		defer func() { exited = true; inside = false }()
		inside = true
		return callback()
	}}
	runErr := errors.New("executor callback failed")
	err := adapter.Bind(operation)(context.Background(), operation, func(context.Context) error {
		if !inside {
			t.Fatal("executor callback escaped owner drain scope")
		}
		return runErr
	})
	if !errors.Is(err, runErr) {
		t.Fatalf("error=%v want=%v", err, runErr)
	}
	if !entered || !exited {
		t.Fatalf("scope lifecycle entered=%t exited=%t", entered, exited)
	}
}

func TestMigrationOwnerDrainAdapterRejectsInvalidBindingBeforeQuiesce(t *testing.T) {
	valid := cm.MigrationOperation{MigrationID: strings.Repeat("1", 32), Token: strings.Repeat("a", 64), FenceSHA256: strings.Repeat("b", 64)}
	cases := []struct {
		name string
		want error
		edit func(*cm.MigrationOperation)
	}{
		{name: "migration id", want: ErrMigrationRolloutState, edit: func(op *cm.MigrationOperation) { op.MigrationID = "" }},
		{name: "token", want: ErrMigrationRolloutState, edit: func(op *cm.MigrationOperation) { op.Token = strings.Repeat("A", 64) }},
		{name: "fence digest", want: ErrMigrationRolloutState, edit: func(op *cm.MigrationOperation) { op.FenceSHA256 = strings.Repeat("c", 63) }},
		{name: "mismatch", want: ErrMigrationRolloutProof, edit: func(op *cm.MigrationOperation) { op.Token = strings.Repeat("c", 64) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			adapter := MigrationOwnerDrainAdapter{Quiesce: func(context.Context, func() error) error { calls++; return nil }}
			bound := valid
			got := valid
			if tc.name == "mismatch" {
				tc.edit(&got)
			} else {
				tc.edit(&bound)
			}
			err := adapter.Bind(bound)(context.Background(), got, func(context.Context) error { return nil })
			if !errors.Is(err, tc.want) {
				t.Fatalf("error=%v want=%v", err, tc.want)
			}
			if calls != 0 {
				t.Fatalf("quiesce calls=%d on rejected binding", calls)
			}
		})
	}

	t.Run("nil context", func(t *testing.T) {
		calls := 0
		adapter := MigrationOwnerDrainAdapter{Quiesce: func(context.Context, func() error) error { calls++; return nil }}
		err := adapter.Bind(valid)(nil, valid, func(context.Context) error { return nil })
		if !errors.Is(err, ErrMigrationRolloutState) || calls != 0 {
			t.Fatalf("error=%v quiesce calls=%d", err, calls)
		}
	})

	t.Run("nil quiesce and run", func(t *testing.T) {
		if err := (MigrationOwnerDrainAdapter{}).Bind(valid)(context.Background(), valid, func(context.Context) error { return nil }); !errors.Is(err, ErrMigrationRolloutState) {
			t.Fatalf("nil quiesce error=%v", err)
		}
		adapter := MigrationOwnerDrainAdapter{Quiesce: func(context.Context, func() error) error { return nil }}
		if err := adapter.Bind(valid)(context.Background(), valid, nil); !errors.Is(err, ErrMigrationRolloutState) {
			t.Fatalf("nil run error=%v", err)
		}
	})
}
