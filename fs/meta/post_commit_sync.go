package meta

import "context"

// PostCommitSyncer optionally scopes one synchronous Update and its immediately
// following Sync to the same operation. Implementations may reuse that exact
// successful commit's consensus proof, but Sync must still perform native
// durability and health checks and propagate their errors. This is not the
// DurableReplicatedCommitter capability and never permits omitting Sync.
//
// The returned finish function must be nonnil. The caller must defer it
// immediately, keep the returned context within
// this operation, and use it only for Update followed by Sync. Finish, an error,
// multiple updates, or consumption prevents reuse. Ordinary Sync and contexts
// retained after finish must retain their original admission behavior.
type PostCommitSyncer interface {
	BeginPostCommitSync(context.Context) (context.Context, func())
}
