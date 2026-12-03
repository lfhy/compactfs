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
}

// metaServiceGeneration is immutable and belongs to one opened Files runtime.
// A fresh authority activation does not transfer that runtime's RAM owners.
type metaServiceGeneration struct {
	authority metaGenerationAuthority
	expected  cm.Status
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
	return nil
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
		if published == nil || published.files == nil || published.gate == nil || published.gate(r.Context()) != nil {
			http.Error(w, "Meta quorum leader unavailable", http.StatusServiceUnavailable)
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
