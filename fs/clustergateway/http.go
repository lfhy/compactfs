package clustergateway

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func decodeBody(w http.ResponseWriter, r *http.Request, out any) error {
	defer r.Body.Close()
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxStateBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("exactly one JSON value required")
	}
	return nil
}

func jsonReply(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, ManagementPrefix) {
		g.manage(w, r)
		return
	}
	if r.URL.Path == "/healthz" {
		g.mu.Lock()
		closed := g.closed
		g.mu.Unlock()
		if closed {
			http.Error(w, "gateway stopped", 503)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		return
	}
	g.forward(w, r)
}

func (g *Gateway) manage(w http.ResponseWriter, r *http.Request) {
	if g.cfg.Key != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get(KeyHeader)), []byte(g.cfg.Key)) != 1 {
		http.Error(w, "mesh key required", http.StatusUnauthorized)
		return
	}
	g.mu.Lock()
	closed := g.closed
	g.mu.Unlock()
	if closed {
		http.Error(w, "gateway stopped", http.StatusServiceUnavailable)
		return
	}
	switch r.URL.Path {
	case ManagementPrefix + "state", ManagementPrefix + "discover":
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		jsonReply(w, g.State())
	case ManagementPrefix + "register":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var registration Registration
		if err := decodeBody(w, r, &registration); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		service, err := g.Register(registration)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		jsonReply(w, service)
	case ManagementPrefix + "join":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var request struct {
			Target string `json:"target"`
		}
		if err := decodeBody(w, r, &request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := g.Join(r.Context(), request.Target); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		jsonReply(w, g.State())
	case ManagementPrefix + "exchange":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var state State
		if err := decodeBody(w, r, &state); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := g.merge(state); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		jsonReply(w, g.State())
	default:
		http.NotFound(w, r)
	}
}

func (g *Gateway) route(r *http.Request) (target, path string, remote bool, err error) {
	kind, id := "meta", ""
	prefix := ""
	exact := false
	path = r.URL.Path
	if strings.HasPrefix(path, ServicePrefix) {
		kind, id, prefix, err = physicalServiceRoute(path)
		if err != nil {
			return "", "", false, err
		}
		exact = true
	}
	if !exact && strings.HasPrefix(path, "/v1/auth/") {
		kind = "auth"
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if !exact && len(parts) >= 4 && parts[0] == "nodes" && parts[1] != "" && parts[2] == "v1" {
		switch parts[3] {
		case "data":
			kind = "data"
		case "compute":
			kind = "compute"
		default:
			return "", "", false, errors.New("unknown node route")
		}
		id = parts[1]
		prefix = "/nodes/" + id
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return "", "", false, netClosed()
	}
	g.expireLocked()
	var chosen *Service
	for _, s := range g.services {
		if s.Kind != kind || id != "" && s.ID != id {
			continue
		}
		if !exact && authorityKind(kind) && s.Role != "leader" {
			continue
		}
		if floor, ok := g.authorities[kind]; !exact && ok && serviceTerm(s).compare(floor) < 0 {
			continue
		}
		local := g.cfg.Region != "" && s.Region == g.cfg.Region
		chosenLocal := chosen != nil && g.cfg.Region != "" && chosen.Region == g.cfg.Region
		if chosen == nil || serviceTerm(s).compare(serviceTerm(*chosen)) > 0 || serviceTerm(s) == serviceTerm(*chosen) && (local && !chosenLocal || local == chosenLocal && s.ID < chosen.ID) {
			copy := s
			chosen = &copy
		}
	}
	if chosen == nil {
		_, observedAuthority := g.authorities[kind]
		if g.cfg.Upstream != "" && !observedAuthority && !exact {
			return g.cfg.Upstream, path, false, nil
		}
		return "", "", false, errors.New("service lease unavailable")
	}
	if chosen.Owner != g.cfg.Advertise {
		return chosen.Owner, path, true, nil
	}
	if id != "" {
		path = strings.TrimPrefix(path, prefix)
	}
	return chosen.Endpoint, path, false, nil
}

func (g *Gateway) forward(w http.ResponseWriter, r *http.Request) {
	if err := g.verifyForward(r); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	hops := r.Header.Get(HopHeader)
	visited := []string{}
	if hops != "" {
		visited = strings.Split(hops, ",")
	}
	if len(visited) >= 8 {
		http.Error(w, "gateway hop limit exceeded", http.StatusLoopDetected)
		return
	}
	for _, hop := range visited {
		if hop == g.cfg.Advertise {
			http.Error(w, "gateway forwarding loop", http.StatusLoopDetected)
			return
		}
	}
	if len(hops) > 8*4096 {
		http.Error(w, "invalid gateway hop history", http.StatusBadRequest)
		return
	}
	target, path, remote, err := g.route(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	if target == g.cfg.Advertise {
		http.Error(w, "gateway forwarding loop", http.StatusLoopDetected)
		return
	}
	u, err := url.Parse(target)
	if err != nil {
		http.Error(w, "invalid service endpoint", http.StatusBadGateway)
		return
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.Transport = g.transport
	proxy.FlushInterval = -1
	director := proxy.Director
	proxy.Director = func(out *http.Request) {
		out.URL.Path = path
		out.URL.RawPath = ""
		director(out)
		out.Header.Set(HopHeader, strings.Join(append(visited, g.cfg.Advertise), ","))
		clearForwardCredentials(out.Header)
		if remote && g.cfg.Key != "" {
			out.Header.Set(ForwardTimeHeader, strconv.FormatInt(time.Now().Unix(), 10))
			out.Header.Set(ForwardSignatureHeader, forwardMAC(g.cfg.Key, target, out))
		}
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		http.Error(w, "cluster service unavailable", http.StatusBadGateway)
	}
	proxy.ServeHTTP(w, r)
}

func statusError(response *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
	return errors.New("gateway HTTP " + strconv.Itoa(response.StatusCode) + ": " + strings.TrimSpace(string(data)))
}
