package meta

import "context"

// CommitAdmission is a precondition evaluated by a durable metadata engine at
// the same serialization point as preparing and appending a replicated batch.
// It may inspect external state, but it must be bounded, cancellation-aware and
// must not recursively update, commit or wait on the metadata engine.
type CommitAdmission func(context.Context) error

// CommitAdmissionEngine is implemented by a metadata engine that runs
// CommitAdmission inside the same durable serialization point as its update.
// Wrappers must expose this method only when their underlying engine does.
type CommitAdmissionEngine interface {
	HonorsCommitAdmission()
}

type commitAdmissionKey struct{}

// WithCommitAdmission attaches an optional admission check to one metadata
// transaction. Memory and eventual engines may ignore it; the strict replica
// engine evaluates it while holding the shared authority gate. Callers must
// treat an engine which cannot honor the check as unsupported rather than
// assuming the mutation was fenced.
func WithCommitAdmission(ctx context.Context, check CommitAdmission) context.Context {
	if check == nil {
		return ctx
	}
	return context.WithValue(ctx, commitAdmissionKey{}, check)
}

// CommitAdmissionFrom returns the admission attached to ctx, if any.
func CommitAdmissionFrom(ctx context.Context) (CommitAdmission, bool) {
	check, ok := ctx.Value(commitAdmissionKey{}).(CommitAdmission)
	return check, ok && check != nil
}
