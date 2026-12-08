package server

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"syscall"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

type metaGenerationAuthority interface {
	Status() cm.Status
	ViewBarrier(context.Context, func(cm.Status) error) error
	DeletionFenceState() (cm.DeletionFence, bool)
}

// metaServiceGeneration is immutable and belongs to one opened Files runtime.
// A fresh authority activation does not transfer that runtime's RAM owners.
// servingDrain is an optional applied-state read injected by the product; it
// makes both the fresh-quorum Gate and the in-Transact Admit refuse a member
// whose exact NodeID has a durable serving drain.
type metaServiceGeneration struct {
	authority    metaGenerationAuthority
	expected     cm.Status
	servingDrain func(string) (cm.ServingDrain, bool)
}

func (g metaServiceGeneration) drained(nodeID string) error {
	if g.servingDrain == nil {
		return nil
	}
	if drain, ok := g.servingDrain(nodeID); ok {
		return fmt.Errorf("%w: %w: node %s drain id=%s epoch=%d", syscall.EBUSY, cm.ErrServingDrained, nodeID, drain.ID, drain.Epoch)
	}
	return nil
}

func (g metaServiceGeneration) check(status cm.Status) error {
	want := g.expected
	if !status.Ready || !status.Active || want.Term == 0 || want.Activation == 0 ||
		status.ClusterID != want.ClusterID || status.NodeID != want.NodeID ||
		status.Incarnation != want.Incarnation || status.Epoch != want.Epoch ||
		status.Term != want.Term || status.Activation != want.Activation {
		return fmt.Errorf("%w: %w: Meta Files service generation unavailable or changed (expected term=%d activation=%d, current term=%d activation=%d)",
			syscall.ESTALE, cm.ErrNotReady, want.Term, want.Activation, status.Term, status.Activation)
	}
	return g.drained(status.NodeID)
}

// Gate performs fresh quorum admission and checks the captured generation in
// that same view; Check followed by a separate Status read would mix cuts.
func (g metaServiceGeneration) Gate(ctx context.Context) error {
	return g.authority.ViewBarrier(ctx, g.check)
}

// Admit is called inside Authority.Transact/TransactBatch prepare paths,
// including direct mapping and create-with-lease. Status does not acquire the
// Authority gate; Check/ViewBarrier would recurse.
func (g metaServiceGeneration) Admit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := g.AdmitSweep(ctx); err != nil {
		return err
	}
	if fence, active := g.authority.DeletionFenceState(); active {
		// The replicated fence is checked in the same Transact prepare that
		// orders this commit. A publish ordered after the begin can never pass.
		return fmt.Errorf("%w: %w: %s epoch %d",
			syscall.EBUSY, cm.ErrDeletionFenceActive, fence.ID, fence.Epoch)
	}
	return nil
}

// AdmitSweep is the generation-only admission for the GC pruning commit that
// runs while this Meta owns the replicated deletion fence. It must not ignore
// the activation check: a fenced old leader is still not allowed to delete.
func (g metaServiceGeneration) AdmitSweep(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return g.check(g.authority.Status())
}

type metaPublishedFiles struct {
	files          *clusterfs.Server
	gate           func(context.Context) error
	initialization *metaProductInitialization
}

func metaFilesHealth(active *atomic.Pointer[metaPublishedFiles], ready func() error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		published := active.Load()
		if published == nil || published.files == nil || published.gate == nil {
			http.Error(w, "Meta Files service is not published", http.StatusServiceUnavailable)
			return
		}
		if err := published.gate(r.Context()); err != nil {
			http.Error(w, "Meta quorum leader unavailable: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		if err := ready(); err != nil {
			http.Error(w, "Meta placement is waiting for three healthy Data nodes", http.StatusServiceUnavailable)
			return
		}
		if active.Load() != published {
			http.Error(w, "Meta Files service changed during health admission", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}
