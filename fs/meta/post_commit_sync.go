package meta

import "context"

// PostCommitSyncer optionally scopes one synchronous Update and its immediately
// following Sync to the same operation. Implementations may reuse that exact
// successful commit's consensus proof, but Sync must still perform native
// durability and health checks and propagate their errors. PostCommitRangeSyncer
// separately covers an already-applied ordered range; this scalar capability is
// not a general permission to omit Sync.
//
// The returned finish function must be nonnil. The caller must defer it
// immediately, keep the returned context within
// this operation, and use it only for Update followed by Sync. Finish, an error,
// multiple updates, or consumption prevents reuse. Ordinary Sync and contexts
// retained after finish must retain their original admission behavior.
type PostCommitSyncer interface {
	BeginPostCommitSync(context.Context) (context.Context, func())
}

// PostCommitRangeProof is the narrow, transport-free part of an exact Authority
// batch proof. It intentionally exposes no cut fields: the engine that issued
// the proof must perform the full identity, runtime, domain, sequence and
// applied-cut checks before returning true.
type PostCommitRangeProof interface {
	Revoke()
}

// PostCommitRangeSyncer optionally confirms that a ready post-publication
// native Sync already covered one exact Authority application sequence inside
// the proven range. A later WAL-only suffix may own the range tail; membership
// is identity, not tail equality. ConfirmPostCommitRange returns true only when
// that exact domain sequence remains the stable applied cut under Authority's gate and Apply lock. The proof is
// consumed at most once. False,nil means the caller must execute its original
// fresh barrier and native Sync; errors are closed failures and must not fall
// back. This capability never applies to scalar proofs, HashiCorp/paired
// engines, history, or a range with pending cleanup.
type PostCommitRangeSyncer interface {
	PostCommitSyncer
	ConfirmPostCommitRange(context.Context, PostCommitRangeProof, uint64) (bool, error)
}
