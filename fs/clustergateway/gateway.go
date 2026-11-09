// Package clustergateway provides a peer mesh for service discovery and HTTP
// forwarding. Its leases do not provide metadata consensus or leader election.
package clustergateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/utils"
)

const (
	ProtocolVersion  = 1
	ManagementPrefix = "/v1/gateway/"
	KeyHeader        = "X-Cpfs-Mesh-Key"
	HopHeader        = "X-Cpfs-Gateway-Hops"
	maxStateBytes    = 2 << 20
)

type Config struct {
	Advertise, StatePath, Upstream, ClusterID, Key string
	Region                                         string
	Peers                                          []string
	// OnPeers persists an updated peer set before it becomes visible. It runs
	// serially under the gateway lock and must not call back into the gateway.
	// Use either this callback or StatePath, never both.
	OnPeers                      func([]string) error
	Lease, SyncInterval, Timeout time.Duration
	MaxPeers, MaxServices        int
}

// Registration contains a service's current address and authority role. Meta
// roles and epochs come from its existing authority, never a mesh election.
type Registration struct {
	ID        string        `json:"id"`
	Kind      string        `json:"kind"`
	Endpoint  string        `json:"endpoint"`
	ClusterID string        `json:"cluster_id"`
	Role      string        `json:"role,omitempty"`
	Epoch     uint64        `json:"epoch,omitempty"`
	Term      uint64        `json:"term,omitempty"`
	Region    string        `json:"region,omitempty"`
	TTL       time.Duration `json:"ttl,omitempty"`
}

// Service is an origin-stamped lease. Exchanging it never extends Expires.
type Service struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Endpoint  string    `json:"endpoint"`
	ClusterID string    `json:"cluster_id"`
	Role      string    `json:"role,omitempty"`
	Epoch     uint64    `json:"epoch,omitempty"`
	Term      uint64    `json:"term,omitempty"`
	Region    string    `json:"region,omitempty"`
	Owner     string    `json:"owner"`
	Version   uint64    `json:"version"`
	Expires   time.Time `json:"expires"`
}

type State struct {
	Version   int       `json:"version"`
	Address   string    `json:"address"`
	ClusterID string    `json:"cluster_id,omitempty"`
	Region    string    `json:"region,omitempty"`
	Peers     []string  `json:"peers"`
	Services  []Service `json:"services"`
	// Authorities remembers observed leadership generations, independently of
	// lease expiry. It suppresses routing to an older leader, not elects one.
	Authorities map[string]AuthorityTerm `json:"authorities,omitempty"`
}

type AuthorityTerm struct {
	Epoch uint64 `json:"epoch,omitempty"`
	Term  uint64 `json:"term,omitempty"`
}

func (a AuthorityTerm) compare(b AuthorityTerm) int {
	if a.Epoch < b.Epoch || a.Epoch == b.Epoch && a.Term < b.Term {
		return -1
	}
	if a == b {
		return 0
	}
	return 1
}

func authorityKind(kind string) bool { return kind == "meta" || kind == "auth" }

func serviceTerm(s Service) AuthorityTerm { return AuthorityTerm{Epoch: s.Epoch, Term: s.Term} }

func validateAuthorities(terms map[string]AuthorityTerm, clusterID string) error {
	if len(terms) > 2 || len(terms) > 0 && clusterID == "" {
		return errors.New("invalid authority discovery state")
	}
	for kind := range terms {
		if !authorityKind(kind) {
			return errors.New("invalid authority discovery kind")
		}
	}
	return nil
}

// Gateway owns its anti-entropy loop and HTTP transport. The enclosing HTTP
// server/listener (including upgraded sockets) remains the caller's property.
type Gateway struct {
	cfg             Config
	mu              sync.Mutex
	clusterID       string
	peers           map[string]struct{}
	services        map[string]Service
	authorities     map[string]AuthorityTerm
	sequence        uint64
	closed, running bool
	stop            chan struct{}
	done            chan struct{}
	transport       *http.Transport
	client          *http.Client
}

func normalizeAddress(address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" || len(address) > 4096 {
		return "", errors.New("gateway endpoint must be an http(s) URL without credentials, query or fragment")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = ""
	return u.String(), nil
}

func New(cfg Config) (*Gateway, error) {
	var err error
	if len(cfg.Region) > 128 || strings.TrimSpace(cfg.Region) != cfg.Region {
		return nil, errors.New("invalid gateway region")
	}
	if cfg.StatePath != "" && cfg.OnPeers != nil {
		return nil, errors.New("gateway state path and peer persistence callback are mutually exclusive")
	}
	cfg.Advertise, err = normalizeAddress(cfg.Advertise)
	if err != nil {
		return nil, err
	}
	if cfg.Upstream != "" {
		cfg.Upstream, err = normalizeAddress(cfg.Upstream)
		if err != nil {
			return nil, err
		}
		if cfg.Upstream == cfg.Advertise {
			return nil, errors.New("gateway cannot forward to itself")
		}
	}
	if cfg.Lease == 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.SyncInterval == 0 {
		cfg.SyncInterval = time.Second
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 3 * time.Second
	}
	if cfg.MaxPeers == 0 {
		cfg.MaxPeers = 32
	}
	if cfg.MaxServices == 0 {
		cfg.MaxServices = 1024
	}
	if cfg.Lease <= 0 || cfg.Lease > 5*time.Minute || cfg.SyncInterval <= 0 || cfg.Timeout <= 0 || cfg.MaxPeers < 1 || cfg.MaxPeers > 256 || cfg.MaxServices < 1 || cfg.MaxServices > 8192 {
		return nil, errors.New("invalid gateway bounds")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableCompression = true
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 32
	transport.ResponseHeaderTimeout = 30 * time.Second
	g := &Gateway{cfg: cfg, clusterID: cfg.ClusterID, peers: map[string]struct{}{}, services: map[string]Service{}, authorities: map[string]AuthorityTerm{}, stop: make(chan struct{}), done: make(chan struct{}), transport: transport, client: &http.Client{Transport: transport}}
	if cfg.StatePath != "" {
		data, err := os.ReadFile(cfg.StatePath)
		if err == nil {
			var state State
			if len(data) > maxStateBytes || json.Unmarshal(data, &state) != nil || state.Version != ProtocolVersion || state.Address != cfg.Advertise || len(state.Peers) > cfg.MaxPeers {
				return nil, errors.New("invalid persisted gateway identity or peer set")
			}
			if cfg.ClusterID != "" && state.ClusterID != "" && cfg.ClusterID != state.ClusterID {
				return nil, errors.New("persisted gateway belongs to a different cluster")
			}
			if state.ClusterID != "" {
				g.clusterID = state.ClusterID
			}
			if err := validateAuthorities(state.Authorities, state.ClusterID); err != nil {
				return nil, err
			}
			for kind, term := range state.Authorities {
				g.authorities[kind] = term
			}
			for _, peer := range state.Peers {
				if normalized, err := normalizeAddress(peer); err != nil || peer != normalized || peer == cfg.Advertise {
					return nil, errors.New("invalid persisted gateway peer")
				}
				g.peers[peer] = struct{}{}
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	for _, peer := range cfg.Peers {
		normalized, err := normalizeAddress(peer)
		if err != nil {
			return nil, err
		}
		if normalized == cfg.Advertise {
			continue
		}
		g.peers[normalized] = struct{}{}
	}
	if len(g.peers) > cfg.MaxPeers {
		return nil, errors.New("gateway peer capacity reached")
	}
	return g, nil
}

func serviceKey(kind, id string) string { return kind + "/" + id }

func validateService(s Service, maxTTL time.Duration) error {
	if s.ID == "" || len(s.ID) > 128 || strings.ContainsAny(s.ID, "/\\") || s.ClusterID == "" || len(s.ClusterID) > 256 || s.Version == 0 || s.Expires.IsZero() || time.Until(s.Expires) > maxTTL+time.Second {
		return errors.New("invalid service identity or lease")
	}
	if len(s.Region) > 128 || strings.TrimSpace(s.Region) != s.Region {
		return errors.New("invalid service region")
	}
	switch s.Kind {
	case "auth", "meta", "data", "compute":
	default:
		return errors.New("unsupported service kind")
	}
	if authorityKind(s.Kind) && s.Role != "leader" && s.Role != "follower" {
		return errors.New("authority service requires an explicit role")
	}
	if _, err := normalizeAddress(s.Endpoint); err != nil {
		return err
	}
	if _, err := normalizeAddress(s.Owner); err != nil {
		return err
	}
	return nil
}

func (g *Gateway) expireLocked() {
	now := time.Now()
	for key, s := range g.services {
		if !now.Before(s.Expires) {
			delete(g.services, key)
		}
	}
}

func (g *Gateway) stateLocked() State {
	g.expireLocked()
	s := State{Version: ProtocolVersion, Address: g.cfg.Advertise, ClusterID: g.clusterID, Region: g.cfg.Region, Peers: make([]string, 0, len(g.peers)), Services: make([]Service, 0, len(g.services)), Authorities: make(map[string]AuthorityTerm, len(g.authorities))}
	for kind, term := range g.authorities {
		s.Authorities[kind] = term
	}
	for peer := range g.peers {
		s.Peers = append(s.Peers, peer)
	}
	sort.Strings(s.Peers)
	for _, service := range g.services {
		s.Services = append(s.Services, service)
	}
	sort.Slice(s.Services, func(i, j int) bool {
		return serviceKey(s.Services[i].Kind, s.Services[i].ID) < serviceKey(s.Services[j].Kind, s.Services[j].ID)
	})
	return s
}

func (g *Gateway) State() State { g.mu.Lock(); defer g.mu.Unlock(); return g.stateLocked() }

func (g *Gateway) persistLocked() error {
	if g.cfg.OnPeers != nil {
		peers := make([]string, 0, len(g.peers))
		for peer := range g.peers {
			peers = append(peers, peer)
		}
		sort.Strings(peers)
		if err := g.cfg.OnPeers(peers); err != nil {
			return err
		}
	}
	if g.cfg.StatePath == "" {
		return nil
	}
	s := g.stateLocked()
	s.Services = nil // Service leases must be renewed by the owner after a restart.
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(g.cfg.StatePath), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(g.cfg.StatePath), ".gateway-peers-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), g.cfg.StatePath); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(g.cfg.StatePath))
}

func (g *Gateway) Register(r Registration) (Service, error) {
	ttl := r.TTL
	if ttl == 0 {
		ttl = g.cfg.Lease
	}
	if ttl <= 0 || ttl > g.cfg.Lease {
		return Service{}, errors.New("service TTL exceeds gateway lease")
	}
	endpoint, err := normalizeAddress(r.Endpoint)
	if err != nil {
		return Service{}, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return Service{}, netClosed()
	}
	g.expireLocked()
	version := uint64(time.Now().UnixNano())
	if version <= g.sequence {
		version = g.sequence + 1
	}
	region := r.Region
	if region == "" {
		region = g.cfg.Region
	}
	s := Service{ID: r.ID, Kind: r.Kind, Endpoint: endpoint, ClusterID: r.ClusterID, Role: r.Role, Epoch: r.Epoch, Term: r.Term, Region: region, Owner: g.cfg.Advertise, Version: version, Expires: time.Now().Add(ttl)}
	if err := validateService(s, g.cfg.Lease); err != nil {
		return Service{}, err
	}
	if g.clusterID != "" && g.clusterID != s.ClusterID {
		return Service{}, errors.New("gateway belongs to a different cluster")
	}
	key := serviceKey(s.Kind, s.ID)
	if previous, ok := g.services[key]; ok && authorityKind(s.Kind) && serviceTerm(s).compare(serviceTerm(previous)) < 0 {
		return Service{}, errors.New("stale authority service registration")
	}
	if _, ok := g.services[key]; !ok && len(g.services) >= g.cfg.MaxServices {
		return Service{}, errors.New("gateway service capacity reached")
	}
	oldCluster := g.clusterID
	oldTerm, hadTerm := g.authorities[s.Kind]
	changed := false
	if authorityKind(s.Kind) && (!hadTerm || serviceTerm(s).compare(oldTerm) > 0) {
		g.authorities[s.Kind] = serviceTerm(s)
		changed = true
	}
	if g.clusterID == "" {
		g.clusterID = s.ClusterID
		changed = true
	}
	if changed {
		if err := g.persistLocked(); err != nil {
			g.clusterID = oldCluster
			if hadTerm {
				g.authorities[s.Kind] = oldTerm
			} else {
				delete(g.authorities, s.Kind)
			}
			return Service{}, err
		}
	}
	g.sequence = version
	g.services[key] = s
	return s, nil
}

func netClosed() error { return errors.New("gateway closed") }

// merge validates the entire state before changing membership. Peer membership
// is durable, while service expiry remains the original owner's timestamp.
func (g *Gateway) merge(state State) error {
	if state.Version != ProtocolVersion || len(state.Peers) > g.cfg.MaxPeers || len(state.Services) > g.cfg.MaxServices {
		return errors.New("invalid gateway state bounds")
	}
	if err := validateAuthorities(state.Authorities, state.ClusterID); err != nil {
		return err
	}
	if address, err := normalizeAddress(state.Address); err != nil || address != state.Address {
		return errors.New("invalid peer address")
	}
	peers := append(append([]string(nil), state.Peers...), state.Address)
	for _, peer := range peers {
		if normalized, err := normalizeAddress(peer); err != nil || peer != normalized {
			return errors.New("invalid peer set")
		}
	}
	for _, s := range state.Services {
		if err := validateService(s, g.cfg.Lease); err != nil {
			return err
		}
		if state.ClusterID == "" || s.ClusterID != state.ClusterID {
			return errors.New("mixed cluster state")
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return netClosed()
	}
	if g.clusterID != "" && state.ClusterID != "" && g.clusterID != state.ClusterID {
		return errors.New("cannot join gateways from different clusters")
	}
	nextPeers := make(map[string]struct{}, len(g.peers)+len(peers))
	for peer := range g.peers {
		nextPeers[peer] = struct{}{}
	}
	for _, peer := range peers {
		if peer != g.cfg.Advertise {
			nextPeers[peer] = struct{}{}
		}
	}
	if len(nextPeers) > g.cfg.MaxPeers {
		return errors.New("gateway peer capacity reached")
	}
	g.expireLocked()
	keys := make(map[string]struct{}, len(g.services)+len(state.Services))
	for key := range g.services {
		keys[key] = struct{}{}
	}
	for _, s := range state.Services {
		if time.Now().Before(s.Expires) {
			keys[serviceKey(s.Kind, s.ID)] = struct{}{}
		}
	}
	if len(keys) > g.cfg.MaxServices {
		return errors.New("gateway service capacity reached")
	}
	oldPeers, oldCluster, oldAuthorities := g.peers, g.clusterID, g.authorities
	nextAuthorities := make(map[string]AuthorityTerm, 2)
	for kind, term := range g.authorities {
		nextAuthorities[kind] = term
	}
	observe := func(kind string, term AuthorityTerm) {
		if !authorityKind(kind) {
			return
		}
		if old, ok := nextAuthorities[kind]; !ok || term.compare(old) > 0 {
			nextAuthorities[kind] = term
		}
	}
	for kind, term := range state.Authorities {
		observe(kind, term)
	}
	for _, s := range state.Services {
		observe(s.Kind, serviceTerm(s))
	}
	changed := len(nextPeers) != len(g.peers)
	for kind, term := range nextAuthorities {
		if old, ok := g.authorities[kind]; !ok || old != term {
			changed = true
		}
	}
	g.authorities = nextAuthorities
	g.peers = nextPeers
	if g.clusterID == "" && state.ClusterID != "" {
		g.clusterID = state.ClusterID
		changed = true
	}
	if changed {
		if err := g.persistLocked(); err != nil {
			g.peers, g.clusterID, g.authorities = oldPeers, oldCluster, oldAuthorities
			return err
		}
	}
	for _, s := range state.Services {
		if !time.Now().Before(s.Expires) || s.Owner == g.cfg.Advertise {
			continue
		}
		key := serviceKey(s.Kind, s.ID)
		previous, ok := g.services[key]
		termOrder := serviceTerm(s).compare(serviceTerm(previous))
		if !ok || authorityKind(s.Kind) && termOrder > 0 || (!authorityKind(s.Kind) || termOrder == 0) && (s.Version > previous.Version || s.Version == previous.Version && s.Owner > previous.Owner) {
			g.services[key] = s
		}
	}
	return nil
}

func (g *Gateway) exchange(ctx context.Context, target string) error {
	call, cancel := context.WithTimeout(ctx, g.cfg.Timeout)
	defer cancel()
	var state State
	if err := callJSON(call, g.client, target+ManagementPrefix+"exchange", g.cfg.Key, g.State(), &state); err != nil {
		return err
	}
	if state.Address != target {
		return errors.New("gateway returned a different peer address")
	}
	return g.merge(state)
}

// Join exchanges both peers' membership. Neither gateway becomes the parent.
func (g *Gateway) Join(ctx context.Context, target string) error {
	address, err := normalizeAddress(target)
	if err != nil {
		return err
	}
	if address == g.cfg.Advertise {
		return errors.New("gateway cannot join itself")
	}
	return g.exchange(ctx, address)
}

func (g *Gateway) Run(ctx context.Context) error {
	g.mu.Lock()
	if g.closed || g.running {
		g.mu.Unlock()
		return errors.New("gateway maintenance already started or closed")
	}
	g.running = true
	g.mu.Unlock()
	defer close(g.done)
	loop, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-g.stop:
			cancel()
		case <-loop.Done():
		}
	}()
	ticker := time.NewTicker(g.cfg.SyncInterval)
	defer ticker.Stop()
	for {
		state := g.State()
		var wg sync.WaitGroup
		slots := make(chan struct{}, 4)
		for _, peer := range state.Peers {
			select {
			case slots <- struct{}{}:
			case <-loop.Done():
				wg.Wait()
				return nil
			}
			wg.Add(1)
			go func(peer string) { defer wg.Done(); defer func() { <-slots }(); _ = g.exchange(loop, peer) }(peer)
		}
		wg.Wait()
		select {
		case <-loop.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (g *Gateway) Close() error {
	g.mu.Lock()
	if !g.closed {
		g.closed = true
		close(g.stop)
	}
	running := g.running
	g.mu.Unlock()
	if running {
		<-g.done
	}
	g.transport.CloseIdleConnections()
	return nil
}

func (g *Gateway) String() string { return fmt.Sprintf("gateway %s", g.cfg.Advertise) }
