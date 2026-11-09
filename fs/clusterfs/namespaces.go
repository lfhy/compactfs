package clusterfs

import (
	"context"
	"errors"
	"sort"
)

// SetNamespaceResolver is called once before publishing the router.
func (s *Server) SetNamespaceResolver(resolve func(context.Context, string) (*Server, error)) {
	s.cfg.ResolveNamespace = resolve
}

func (s *Server) namespace(id string) *Server {
	if id == s.cfg.NamespaceID {
		return s
	}
	s.namespaceMu.RLock()
	defer s.namespaceMu.RUnlock()
	return s.cfg.Namespaces[id]
}

// AddNamespace publishes a fully initialized service. Ownership transfers only
// on success; the caller closes an unpublished child after any error.
func (s *Server) AddNamespace(id string, child *Server) error {
	s.namespaceMu.Lock()
	defer s.namespaceMu.Unlock()
	if s.namespaceClosing || id == s.cfg.NamespaceID || child == nil || child.cfg.NamespaceID != id || child.cfg.ClusterID != s.cfg.ClusterID || child.cfg.NodeID != s.cfg.NodeID {
		return errors.New("invalid or closing namespace router")
	}
	if s.cfg.Namespaces == nil {
		s.cfg.Namespaces = map[string]*Server{}
	}
	if s.cfg.Namespaces[id] != nil {
		return errors.New("namespace already published")
	}
	s.cfg.Namespaces[id] = child
	return nil
}

func (s *Server) namespaceChildren() []*Server {
	s.namespaceMu.RLock()
	defer s.namespaceMu.RUnlock()
	return s.namespaceChildrenLocked()
}

func (s *Server) namespaceChildrenLocked() []*Server {
	ids := make([]string, 0, len(s.cfg.Namespaces))
	for id := range s.cfg.Namespaces {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	children := make([]*Server, 0, len(ids))
	for _, id := range ids {
		children = append(children, s.cfg.Namespaces[id])
	}
	return children
}
