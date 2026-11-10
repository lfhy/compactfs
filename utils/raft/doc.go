// Package raft implements fixed-membership Raft with weighted votes and
// priority-biased election delays. Election and commit require strictly more
// than half of the configured voting weight; priority never changes vote share.
//
// A Node owns its durable bbolt WAL and background tasks. Applications supply
// authenticated Call/Handle transport and an idempotent Apply callback for
// opaque committed commands. ReadBarrier obtains a fresh quorum for each call;
// Status is diagnostic and does not authorize a linearizable read.
//
// The implementation retains the complete WAL. It does not implement log
// compaction, snapshot installation or online membership changes.
package raft
