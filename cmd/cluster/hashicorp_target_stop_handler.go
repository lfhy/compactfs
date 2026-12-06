package clusterruntime

import (
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// BuildHashiCorpTargetStopHandler selects an explicitly supplied route first.
// When only the bounded callback is supplied, it binds the callback to the
// exact target-stop marker below intentDirectory and memberID. A nil callback
// leaves the route unavailable; no lifecycle action is inferred.
func BuildHashiCorpTargetStopHandler(intentDirectory, memberID string, direct cluster.RPCHandler, onAccepted func(cm.HashiCorpTargetStopRequest) error) (cluster.RPCHandler, error) {
	if direct != nil {
		return direct, nil
	}
	if onAccepted == nil {
		return nil, nil
	}
	return cm.NewHashiCorpTargetStopHandler(cm.HashiCorpTargetStopIntentPath(intentDirectory), memberID, onAccepted)
}
