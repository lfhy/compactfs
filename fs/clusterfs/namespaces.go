package clusterfs

import "sort"

func (s *Server) namespace(id string) *Server {
	if id == s.cfg.NamespaceID {
		return s
	}
	return s.cfg.Namespaces[id]
}

func (s *Server) namespaceChildren() []*Server {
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
