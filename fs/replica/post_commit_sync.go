package replica

import (
	"context"
	"sync"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

type postCommitSyncKey struct{}

// The scope owns no lock across storage or consensus calls. Its mutex protects
// only this bounded operation's ownership; the proof itself is supplied by an
// actual successful Authority proposal, never by these local flags.
type postCommitSyncScope struct {
	mu                          sync.Mutex
	owner                       *Engine
	updated, updating           bool
	invalid, consumed, finished bool
	proof                       *authority.PostCommitProof
}

// BeginPostCommitSync is used only around core's external mapping publication
// and its existing post-publication Sync. It does not alter ordinary Update or
// Sync and cannot make an engine without native durability eligible.
func (e *Engine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	nested := false
	if old, ok := ctx.Value(postCommitSyncKey{}).(*postCommitSyncScope); ok {
		old.invalidate()
		nested = true
	}
	if !e.durableCommit {
		return ctx, func() {}
	}
	// A retained or nested scoped context cannot start another eligible scope.
	// Only a fresh outer operation can borrow a new proposal proof.
	s := &postCommitSyncScope{owner: e, invalid: nested}
	return context.WithValue(ctx, postCommitSyncKey{}, s), func() {
		s.mu.Lock()
		s.finished = true
		s.revokeProofLocked()
		s.mu.Unlock()
	}
}

func (s *postCommitSyncScope) invalidate() {
	s.mu.Lock()
	s.invalid = true
	s.revokeProofLocked()
	s.mu.Unlock()
}

func (s *postCommitSyncScope) revokeProofLocked() {
	if s.proof != nil {
		s.proof.Revoke()
		s.proof = nil
	}
}

func (e *Engine) postCommitUpdate(ctx context.Context) *postCommitSyncScope {
	s, ok := ctx.Value(postCommitSyncKey{}).(*postCommitSyncScope)
	if !ok {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owner != e || s.updated || s.consumed || s.finished || s.invalid {
		s.invalid = true
		s.revokeProofLocked()
		return nil
	}
	s.updated, s.updating = true, true
	return s
}

func (s *postCommitSyncScope) complete(proof *authority.PostCommitProof, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updating = false
	if err != nil || s.invalid || s.finished || s.consumed {
		s.invalid = true
		s.revokeProofLocked()
		if proof != nil {
			proof.Revoke()
		}
		return
	}
	s.proof = proof
}

func (e *Engine) takePostCommitProof(ctx context.Context) *authority.PostCommitProof {
	s, ok := ctx.Value(postCommitSyncKey{}).(*postCommitSyncScope)
	if !ok {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owner != e || !s.updated || s.updating || s.finished || s.invalid || s.consumed {
		s.invalid = true
		s.revokeProofLocked()
		return nil
	}
	s.consumed = true
	// Retain the issued proof so finish can revoke it even while Sync has
	// taken its copy and is waiting for the Authority gate. Revocation is
	// checked there before admission; it does not cancel an admitted callback.
	return s.proof
}
