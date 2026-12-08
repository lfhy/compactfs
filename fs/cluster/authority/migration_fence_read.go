package authority

import "context"

// migrationFenceReadKey is set only by an owner-drain session that already
// holds an exact Authority operation barrier. It lets a read-only view collect
// a linearized applied cut while the matching migration fence is installed.
// It never authorizes Transact, a fence mutation or a new operation token.
type migrationFenceReadKey struct{}

// WithMigrationFenceRead scopes the next read barrier to one exact migration
// fence. Callers must hold that migration's authenticated operation barrier;
// the Authority still compares the live fence id before relaxing admission.
func WithMigrationFenceRead(ctx context.Context, migrationID string) context.Context {
	if ctx == nil || migrationID == "" {
		return ctx
	}
	return context.WithValue(ctx, migrationFenceReadKey{}, migrationID)
}

func migrationFenceReadAllowed(ctx context.Context, fence MigrationFence, fenced bool) bool {
	if !fenced || ctx == nil {
		return false
	}
	migrationID, ok := ctx.Value(migrationFenceReadKey{}).(string)
	return ok && migrationID != "" && migrationID == fence.MigrationID
}

// migrationFenceReadFor returns the current fence and whether this context may
// read under it. A missing or foreign fence always answers false.
func (a *Authority) migrationFenceReadFor(ctx context.Context) (MigrationFence, bool) {
	fence, ok := a.migrationFenceSnapshot()
	if !ok {
		return MigrationFence{}, false
	}
	return fence, migrationFenceReadAllowed(ctx, fence, true)
}
