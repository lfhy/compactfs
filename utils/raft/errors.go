package raft

import "errors"

// These errors describe consensus admission and durable log outcomes. An
// application adapter may translate them into its own service error vocabulary.
var (
	ErrNotLeader          = errors.New("raft node is not the leader")
	ErrNotReady           = errors.New("raft node is not ready")
	ErrIndeterminate      = errors.New("raft commit outcome is indeterminate")
	ErrDiverged           = errors.New("raft log histories diverged")
	ErrSequence           = errors.New("invalid raft log sequence")
	ErrSnapshotUnverified = errors.New("raft snapshot has not been restored and fully applied")
	ErrClosed             = errors.New("raft node is closed")
)
