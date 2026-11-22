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
// CompactWAL is an explicit, manual primitive that removes only the prefix at
// or below a verified active applied snapshot and records that frontier in a
// separate versioned bbolt bucket. It never accepts a caller-selected cutoff,
// retains the complete S+1..last tail, and is not invoked automatically. Snapshot
// support does not grant a vote, quorum acknowledgement or read permission, and
// InstallSnapshot progress is not an AppendEntries acknowledgement. Online
// membership changes are not implemented.
package raft
