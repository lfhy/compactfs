// Package raft implements fixed-membership Raft with weighted votes and
// priority-biased election delays. Election and commit require strictly more
// than half of the configured voting weight; priority never changes vote share.
//
// A Node owns its durable bbolt WAL and background tasks. Applications supply
// authenticated Call/Handle transport and an idempotent Apply callback for
// opaque committed commands. CreateSnapshot can durably anchor an opaque FSM
// payload at the applied prefix; RestoreSnapshot is invoked before retained
// committed commands are replayed. A lagging follower can install an already
// durable applied snapshot in bounded chunks, then replay S+1. ReadBarrier
// obtains a fresh quorum for each call; Status is diagnostic and does not
// authorize a linearizable read.
//
// The implementation retains the complete WAL. Snapshots do not grant a vote,
// quorum acknowledgement or read permission, and InstallSnapshot progress is
// not an AppendEntries acknowledgement. It does not implement log compaction or
// online membership changes.
package raft
