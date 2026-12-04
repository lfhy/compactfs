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

// A distinct immutable scope binds a proof to one callback and its already
// pinned namespace set. Quiesce keeps the namespace read lock; taking it again
// here could deadlock behind an AddNamespace or Close writer waiting for that
// same callback to return.
type quiesceProofScope struct {
	services []*Server
}

// quiesceProofStateErrorLocked preserves the existing state-error precedence
// even while Quiesce is still draining and has not entered its callback.
func (s *Server) quiesceProofStateErrorLocked() error {
	if s.closed {
		return syscall.ESHUTDOWN
	}
	if !s.quiescing {
		return ErrQuiesceProofUnavailable
	}
	if s.recoveryRequired || s.mutationOps != 0 {
		return syscall.EBUSY
	}
	return nil
}

// QuiesceProof returns a stable snapshot only from inside a Quiesce callback.
// Every published namespace service, including the default service, must have
// its mutation barrier installed and no admitted mutation may remain. The
// method does not install or release a barrier itself.
func (s *Server) QuiesceProof() (QuiesceProof, error) {
	s.mu.Lock()
	if err := s.quiesceProofStateErrorLocked(); err != nil {
		s.mu.Unlock()
		return QuiesceProof{}, err
	}
	scope := s.quiesceProofScope
	if scope == nil {
		s.mu.Unlock()
		return QuiesceProof{}, ErrQuiesceProofUnavailable
	}
	services := scope.services
	s.mu.Unlock()
	proof := QuiesceProof{
		Version:    QuiesceProofVersion,
		ClusterID:  s.cfg.ClusterID,
		NodeID:     s.cfg.NodeID,
		Namespaces: make([]QuiesceNamespaceProof, 0, len(services)),
	}
	for _, service := range services {
		service.mu.Lock()
		if err := service.quiesceProofStateErrorLocked(); err != nil {
			service.mu.Unlock()
			return QuiesceProof{}, err
		}
		proof.Namespaces = append(proof.Namespaces, QuiesceNamespaceProof{
			NamespaceID: service.cfg.NamespaceID, MetadataInstance: service.metadataInstance,
			MutationOps: 0,
		})
		service.mu.Unlock()
	}
	// A concurrent caller may outlive the capture callback while inspecting a
	// child. It must not return a proof from an ended or replacement window.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.quiesceProofScope != scope {
		return QuiesceProof{}, ErrQuiesceProofUnavailable
	}
	if err := s.quiesceProofStateErrorLocked(); err != nil {
		return QuiesceProof{}, err
	}
	return proof, nil
}
