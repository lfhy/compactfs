package hashicorpraft

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/utils/raftstore"
)

// StoreObservation binds one local store transaction to the immutable Node
// identity and its exact static configuration. Snapshot files and FSM state
// are excluded. This is not a commit/applied, leadership, quorum or serving
// proof; a caller must separately bind validated snapshot coverage and its
// authorized live transition. In particular, sparse logs do not prove a
// complete prefix merely because this observation succeeded.
type StoreObservation struct {
	Version  uint32
	Identity Identity
	Store    raftstore.Observation
	SHA256   string
}

// ObserveStore captures the already owned live store without reading mutable
// raft.db bytes through another descriptor. The existing start/close lifecycle
// guard keeps the store handle alive through its read transaction; it does not
// serialize Raft writes or establish distributed consistency. Cancellation
// cannot interrupt waiting for that guard or bbolt transaction acquisition.
func (n *Node) ObserveStore(ctx context.Context, limits raftstore.ObservationLimits) (StoreObservation, error) {
	var zero StoreObservation
	if ctx == nil {
		return zero, errors.New("hashicorpraft: nil observation context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	n.startMu.Lock()
	defer n.startMu.Unlock()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if _, err := n.running(); err != nil {
		return zero, err
	}
	n.mu.Lock()
	store, identity := n.store, n.identity
	n.mu.Unlock()
	if store == nil {
		return zero, ErrNotStarted
	}
	observed, err := store.Observe(ctx, limits)
	if err != nil {
		return zero, err
	}
	validator := newStaticConfigurationLogStore(store, identity, n.opts.Membership, n.opts.Members)
	for i := range observed.Logs {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if err := validator.validate(&observed.Logs[i]); err != nil {
			return zero, fmt.Errorf("observe configuration: %w", err)
		}
	}
	if _, err := n.running(); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	out := StoreObservation{Version: 1, Identity: identity, Store: observed}
	canonical, err := json.Marshal(struct {
		Version     uint32
		Identity    Identity
		StoreSHA256 string
	}{out.Version, identity, observed.SHA256})
	if err != nil {
		return zero, err
	}
	digest := sha256.Sum256(append([]byte("compactfs-hashicorp-store-observation-v1\x00"), canonical...))
	out.SHA256 = hex.EncodeToString(digest[:])
	return out, nil
}
