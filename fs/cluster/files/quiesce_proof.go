package files

import (
	"errors"
	"syscall"
)

// ErrQuiesceProofUnavailable means the caller sampled outside the callback
// that owns the filesystem barrier (or the barrier was not complete).
var ErrQuiesceProofUnavailable = errors.New("filesystem quiesce proof is unavailable")

// QuiesceProofVersion identifies the local filesystem-barrier proof shape.
// It is intentionally separate from the Authority migration-fence format:
// this package can prove only that its own namespace services are drained and
// flushed while a Quiesce callback runs.
const QuiesceProofVersion = 1

// QuiesceNamespaceProof identifies one namespace service covered by a
// Quiesce barrier. MetadataInstance changes whenever a Server process is
// recreated, so a caller cannot silently reuse a proof from an older service
// instance.
type QuiesceNamespaceProof struct {
	NamespaceID      string `json:"namespace_id"`
	MetadataInstance string `json:"metadata_instance"`
	MutationOps      int    `json:"mutation_ops"`
}

// QuiesceProof is a local, callback-scoped barrier observation. It is valid
// only while the callback passed to Server.Quiesce is running. It does not
// prove an Authority cut, native-domain watermark, peer state, cross-host
// isolation, or power-loss durability; callers must bind it to an Authority
// migration fence and their own native proof before serving a target.
type QuiesceProof struct {
	Version    int                     `json:"version"`
	ClusterID  string                  `json:"cluster_id"`
	NodeID     string                  `json:"node_id"`
	Namespaces []QuiesceNamespaceProof `json:"namespaces"`
}

// QuiesceProof returns a stable snapshot only from inside a Quiesce callback.
// Every published namespace service, including the default service, must have
// its mutation barrier installed and no admitted mutation may remain. The
// method does not install or release a barrier itself.
func (s *Server) QuiesceProof() (QuiesceProof, error) {
	s.namespaceMu.RLock()
	defer s.namespaceMu.RUnlock()
	services := make([]*Server, 0, 1+len(s.cfg.Namespaces))
	services = append(services, s)
	services = append(services, s.namespaceChildrenLocked()...)
	proof := QuiesceProof{
		Version:    QuiesceProofVersion,
		ClusterID:  s.cfg.ClusterID,
		NodeID:     s.cfg.NodeID,
		Namespaces: make([]QuiesceNamespaceProof, 0, len(services)),
	}
	for _, service := range services {
		service.mu.Lock()
		if service.closed {
			service.mu.Unlock()
			return QuiesceProof{}, syscall.ESHUTDOWN
		}
		if !service.quiescing {
			service.mu.Unlock()
			return QuiesceProof{}, ErrQuiesceProofUnavailable
		}
		if service.recoveryRequired {
			service.mu.Unlock()
			return QuiesceProof{}, syscall.EBUSY
		}
		if service.mutationOps != 0 {
			service.mu.Unlock()
			return QuiesceProof{}, syscall.EBUSY
		}
		proof.Namespaces = append(proof.Namespaces, QuiesceNamespaceProof{
			NamespaceID: service.cfg.NamespaceID, MetadataInstance: service.metadataInstance,
			MutationOps: 0,
		})
		service.mu.Unlock()
	}
	return proof, nil
}
