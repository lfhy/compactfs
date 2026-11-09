package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lfhy/compactfs/utils"
)

const HeaderGateSignature = "X-Cpfs-Gate-Signature"

type AuthorityGateState struct {
	Version     int    `json:"version"`
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
}

// PersistentGate owns its small durable epoch record and dynamic credential
// verifier. Node keys remain offline; changing authority epochs never exports
// them to clients or replaces storage incarnation identity.
type PersistentGate struct {
	mu         sync.RWMutex
	operations sync.RWMutex
	path       string
	cfg        Config
	state      AuthorityGateState
	authority  *Authority
}

func OpenPersistentGate(path string, cfg Config) (*PersistentGate, error) {
	if path == "" || cfg.OwnKeys == nil || cfg.NodeID == "" || (cfg.Role != "data" && cfg.Role != "compress") {
		return nil, errors.New("node role and own keys required for persistent gate")
	}
	g := &PersistentGate{path: path, cfg: cfg, state: AuthorityGateState{Version: ProtocolVersion, ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Epoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation}}
	if g.state.Epoch == 0 {
		g.state.Epoch = 1
	}
	body, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(body, &g.state); err != nil {
			return nil, err
		}
		if g.state.Version != ProtocolVersion || g.state.ClusterID != cfg.ClusterID || g.state.NodeID != cfg.NodeID || g.state.Epoch < cfg.AuthEpoch || g.state.Incarnation == "" {
			return nil, errors.New("persistent authority gate identity mismatch")
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if err = g.persist(g.state); err != nil {
			return nil, err
		}
	} else {
		return nil, err
	}
	authority, err := g.makeAuthority(g.state)
	if err != nil {
		return nil, err
	}
	g.authority = authority
	return g, nil
}
func (g *PersistentGate) makeAuthority(s AuthorityGateState) (*Authority, error) {
	return NewAuthority(AuthorityConfig{ClusterID: s.ClusterID, Incarnation: s.Incarnation, AuthEpoch: s.Epoch, Nodes: map[string]NodeKeys{s.NodeID: *g.cfg.OwnKeys}})
}
func (g *PersistentGate) persist(s AuthorityGateState) error {
	if err := os.MkdirAll(filepath.Dir(g.path), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(g.path), ".authority-gate-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	body, err := json.Marshal(s)
	if err == nil {
		_, err = f.Write(body)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), g.path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(g.path))
}
func (g *PersistentGate) State() AuthorityGateState {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state
}
func (g *PersistentGate) Authority() *Authority {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.authority
}
func GateSignature(key string, body []byte) string {
	return SignResponseProof(key, append([]byte("cpfs-authority-gate-v1\n"), body...))
}
func VerifyGateSignature(key string, body []byte, signature string) error {
	return VerifyResponseProof(key, append([]byte("cpfs-authority-gate-v1\n"), body...), signature)
}
func (g *PersistentGate) Update(next AuthorityGateState) error {
	g.operations.Lock()
	defer g.operations.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	current := g.state
	if next.Version != ProtocolVersion || next.ClusterID != current.ClusterID || next.NodeID != current.NodeID || next.Incarnation == "" || next.Epoch < current.Epoch || next.Epoch == current.Epoch && next.Incarnation != current.Incarnation {
		return Error(CodePermissionDenied, "authority gate cannot move backward or change incarnation at the same epoch")
	}
	if next == current {
		return nil
	}
	authority, err := g.makeAuthority(next)
	if err != nil {
		return err
	}
	if err = g.persist(next); err != nil {
		return err
	}
	g.state = next
	g.authority = authority
	return nil
}
func (g *PersistentGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<10))
	if err != nil || len(body) >= 16<<10 || VerifyGateSignature(g.cfg.OwnKeys.TokenKey, body, r.Header.Get(HeaderGateSignature)) != nil {
		http.Error(w, "invalid authority gate proof", http.StatusForbidden)
		return
	}
	var next AuthorityGateState
	if err := json.Unmarshal(body, &next); err != nil {
		http.Error(w, "invalid authority gate", http.StatusBadRequest)
		return
	}
	if err := g.Update(next); err != nil {
		http.Error(w, "authority gate update refused", http.StatusForbidden)
		return
	}
	reply, _ := json.Marshal(g.State())
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(HeaderGateSignature, GateSignature(g.cfg.OwnKeys.TokenKey, reply))
	_, _ = w.Write(reply)
}

// Guard orders a destructive operation before an epoch change. The callback
// may call Authority/State; it must not recursively update this gate.
func (g *PersistentGate) Guard(ctx context.Context, fn func() error) error {
	for !g.operations.TryRLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	defer g.operations.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}
func InstallAuthorityGate(ctx context.Context, client *http.Client, endpoint string, keys NodeKeys, next AuthorityGateState) error {
	body, err := json.Marshal(next)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint+"/v1/authority/gate", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set(HeaderGateSignature, GateSignature(keys.TokenKey, body))
	req.Header.Set("Content-Type", "application/json")
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return errors.New("Data authority gate was not acknowledged")
	}
	reply, err := io.ReadAll(io.LimitReader(response.Body, 16<<10))
	if err != nil {
		return err
	}
	if err = VerifyGateSignature(keys.TokenKey, reply, response.Header.Get(HeaderGateSignature)); err != nil {
		return err
	}
	var actual AuthorityGateState
	if err = json.Unmarshal(reply, &actual); err != nil {
		return err
	}
	if actual != next {
		return errors.New("Data acknowledged a different authority gate")
	}
	return nil
}
