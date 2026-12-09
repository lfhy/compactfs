package server

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// beginMetaServingDrain samples the local Files owner barrier and records the
// member's serving generation as drained at that cut. The callback runs only
// after every mutating admission has drained, every shared file and the
// configured writeback backend have been flushed, and the callback-scoped
// QuiesceProof is available. The detached context keeps a committed control
// record from being abandoned merely because the operator RPC disconnected.
func beginMetaServingDrain(ctx context.Context, authority *cm.Authority, files func() *clusterfs.Server) (cm.ServingDrain, error) {
	var zero cm.ServingDrain
	if authority == nil {
		return zero, fmt.Errorf("%w: Meta authority is unavailable", cm.ErrNotReady)
	}
	status := authority.Status()
	if status.NodeID == "" {
		return zero, fmt.Errorf("%w: Meta authority has no local node identity", cm.ErrNotReady)
	}
	if current, ok := authority.ServingDrain(status.NodeID); ok {
		return current, fmt.Errorf("%w: node %s drain id=%s epoch=%d", cm.ErrServingDrained, status.NodeID, current.ID, current.Epoch)
	}
	if status.Role != cm.Leader || !status.Active || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return zero, fmt.Errorf("%w: serving drain begin requires the contacted member to be the active stable leader", cm.ErrNotReady)
	}
	if files == nil {
		return zero, fmt.Errorf("%w: Meta filesystem service is unavailable", cm.ErrNotReady)
	}
	service := files()
	if service == nil {
		return zero, fmt.Errorf("%w: Meta filesystem service is not published", cm.ErrNotReady)
	}
	// The applied drain retires this Files generation. Register the hold before
	// the proposal so retirement cannot cancel the Files-owned control RPC
	// between the durable apply and the caller's acknowledgement. The hold is
	// released only after the writer attempts the response (or the connection
	// ends); retrying begin would be wrong because the record already exists.
	release := service.HoldRetirement()
	if written := cluster.RPCResponseWritten(ctx); written != nil {
		go func() {
			select {
			case <-written:
			case <-ctx.Done():
			}
			release()
		}()
	} else {
		defer release()
	}
	var drain cm.ServingDrain
	err := service.Quiesce(ctx, func() error {
		proof, err := service.QuiesceProof()
		if err != nil {
			return err
		}
		// Files deliberately uses the stable Meta gateway identity ("meta"),
		// while Authority names the voting member (for example "meta-2"). The
		// callback itself is already bound to this process and Authority binds
		// the drain record to status.NodeID, so requiring those two namespaces
		// to be equal would reject every real multi-Meta process.
		if proof.Version != clusterfs.QuiesceProofVersion || proof.NodeID == "" || proof.ClusterID != status.ClusterID ||
			len(proof.Namespaces) == 0 {
			return fmt.Errorf("%w: local Files quiesce proof differs from the Authority member: proof version=%d cluster=%q files_node=%q namespaces=%d; authority cluster=%q member=%q",
				cm.ErrServingDrainMismatch, proof.Version, proof.ClusterID, proof.NodeID, len(proof.Namespaces), status.ClusterID, status.NodeID)
		}
		evidence, err := json.Marshal(proof)
		if err != nil {
			return err
		}
		evidence, err = canonicalJSONObject(evidence)
		if err != nil {
			return err
		}
		// Once the local barrier has drained admitted mutations, the durable
		// record must not be canceled mid-proposal by a disconnected admin RPC.
		drain, err = authority.BeginServingDrain(context.WithoutCancel(ctx), evidence)
		return err
	})
	if err != nil {
		return zero, err
	}
	if drain.NodeID != status.NodeID {
		return zero, fmt.Errorf("%w: serving drain published for %q instead of local %q", cm.ErrServingDrainMismatch, drain.NodeID, status.NodeID)
	}
	return drain, nil
}
