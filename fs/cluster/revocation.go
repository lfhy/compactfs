package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

// CredentialRevocation is a monotonically advancing minimum accepted revision.
// Disabled entries are retained as tombstones, including after key deletion.
type CredentialRevocation struct {
	Sequence uint64 `json:"sequence"`
	AK       string `json:"ak"`
	Revision uint64 `json:"revision"`
	Disabled bool   `json:"disabled"`
}

type RevocationUpdate struct {
	Authority AuthorityGateState     `json:"authority"`
	Since     uint64                 `json:"since"`
	Entries   []CredentialRevocation `json:"entries"`
}

// RevocationGate owns an in-memory admission table backed by a transactional
// local database. No disk or network lookup occurs on the data hot path.
type RevocationGate struct {
	operations sync.RWMutex
	mu         sync.RWMutex
	path       string
	gate       *PersistentGate
	authority  AuthorityGateState
	sequence   uint64
	entries    map[string]CredentialRevocation
}

var revocationBucket = []byte("credential-revisions-v1")
var revocationStateBucket = []byte("credential-revision-state-v1")
var revocationStateKey = []byte("header")

type revocationState struct {
	Version   int                `json:"version"`
	Authority AuthorityGateState `json:"authority"`
	Sequence  uint64             `json:"sequence"`
}

func validRevocationGeneration(previous, current AuthorityGateState) error {
	if previous.Version != ProtocolVersion || previous.ClusterID != current.ClusterID || previous.NodeID != current.NodeID || previous.Incarnation == "" || previous.Epoch == 0 || previous.Epoch > current.Epoch || previous.Epoch == current.Epoch && previous.Incarnation != current.Incarnation {
		return errors.New("revocation database authority generation mismatch")
	}
	return nil
}

func putRevocationState(tx *bolt.Tx, state AuthorityGateState, sequence uint64) error {
	b, err := tx.CreateBucketIfNotExists(revocationStateBucket)
	if err != nil {
		return err
	}
	body, err := json.Marshal(revocationState{Version: 1, Authority: state, Sequence: sequence})
	if err != nil {
		return err
	}
	return b.Put(revocationStateKey, body)
}

func OpenRevocationGate(path string, gate *PersistentGate) (*RevocationGate, error) {
	if gate == nil || path == "" {
		return nil, errors.New("revocation database and authority gate required")
	}
	g := &RevocationGate{path: path, gate: gate, entries: map[string]CredentialRevocation{}}
	err := gate.Guard(context.Background(), func() error {
		db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
		if err != nil {
			return err
		}
		defer db.Close()
		g.authority = gate.State()
		return db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists(revocationBucket)
			if err != nil {
				return err
			}
			if err = b.ForEach(func(k, v []byte) error {
				var r CredentialRevocation
				if json.Unmarshal(v, &r) != nil || r.AK != string(k) || r.Sequence == 0 || r.Revision == 0 {
					return errors.New("corrupt credential revocation database")
				}
				g.entries[r.AK] = r
				return nil
			}); err != nil {
				return err
			}
			if stateBucket := tx.Bucket(revocationStateBucket); stateBucket != nil {
				body := stateBucket.Get(revocationStateKey)
				var saved revocationState
				if json.Unmarshal(body, &saved) != nil || saved.Version != 1 {
					return errors.New("corrupt credential revocation state")
				}
				if err := validRevocationGeneration(saved.Authority, g.authority); err != nil {
					return err
				}
				if saved.Authority == g.authority {
					g.sequence = saved.Sequence
				}
			}
			// Legacy databases and a newer authority start their feed at zero.
			// Per-key floors survive; event sequence numbers belong to a generation.
			return putRevocationState(tx, g.authority, g.sequence)
		})
	})
	return g, err
}

func (g *RevocationGate) Check(grant Grant) error {
	if grant.OriginAccessKeyID == "" {
		return nil
	}
	g.mu.RLock()
	r, ok := g.entries[grant.OriginAccessKeyID]
	g.mu.RUnlock()
	if ok && (r.Disabled || grant.CredentialRevision < r.Revision) {
		return Error(CodeUnauthenticated, "credential revoked")
	}
	return nil
}

func (g *RevocationGate) Sequence() (uint64, error) {
	_, sequence, err := g.snapshot(context.Background())
	return sequence, err
}

// alignLocked durably resets only the feed cursor after an authority advance.
// The gate operation lock, g.operations and g.mu must be held in that order.
func (g *RevocationGate) alignLocked(state AuthorityGateState) error {
	if state == g.authority {
		return nil
	}
	if err := validRevocationGeneration(g.authority, state); err != nil {
		return err
	}
	db, err := bolt.Open(g.path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return err
	}
	err = db.Update(func(tx *bolt.Tx) error { return putRevocationState(tx, state, 0) })
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	g.authority, g.sequence = state, 0
	return nil
}

func (g *RevocationGate) snapshot(ctx context.Context) (AuthorityGateState, uint64, error) {
	var state AuthorityGateState
	var sequence uint64
	err := g.gate.Guard(ctx, func() error {
		state = g.gate.State()
		g.mu.RLock()
		if state == g.authority {
			sequence = g.sequence
			g.mu.RUnlock()
			return nil
		}
		g.mu.RUnlock()
		g.operations.Lock()
		defer g.operations.Unlock()
		g.mu.Lock()
		defer g.mu.Unlock()
		if err := g.alignLocked(state); err != nil {
			return err
		}
		sequence = g.sequence
		return nil
	})
	return state, sequence, err
}

func (g *RevocationGate) Update(u RevocationUpdate) error {
	return g.gate.Guard(context.Background(), func() error { return g.update(u) })
}

func (g *RevocationGate) update(u RevocationUpdate) error {
	g.operations.Lock()
	defer g.operations.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	state := g.gate.State()
	if err := g.alignLocked(state); err != nil {
		return err
	}
	if u.Authority != state || u.Since != g.sequence || len(u.Entries) > 10000 {
		return Error(CodeConflict, "revocation generation or cursor mismatch")
	}
	seq := g.sequence
	prepared := make([]CredentialRevocation, 0, len(u.Entries))
	latest := make(map[string]CredentialRevocation, len(u.Entries))
	for _, r := range u.Entries {
		if r.Sequence <= seq || r.AK == "" || len(r.AK) > 256 || r.Revision == 0 {
			return Error(CodeInvalidArgument, "invalid revocation sequence")
		}
		old, ok := latest[r.AK]
		if !ok {
			old, ok = g.entries[r.AK]
		}
		if ok && r.Revision < old.Revision {
			if !r.Disabled {
				return Error(CodePermissionDenied, "credential revision cannot regress")
			}
			// A restored Auth retires historical AKs. Its lower revision must
			// strengthen the tombstone without lowering a node's durable floor.
			r.Revision = old.Revision
		}
		seq = r.Sequence
		latest[r.AK] = r
		prepared = append(prepared, r)
	}
	db, err := bolt.Open(g.path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(revocationBucket)
		for _, r := range prepared {
			v, err := json.Marshal(r)
			if err != nil {
				return err
			}
			if err = b.Put([]byte(r.AK), v); err != nil {
				return err
			}
		}
		return putRevocationState(tx, state, seq)
	})
	closeErr := db.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	for _, r := range prepared {
		g.entries[r.AK] = r
	}
	g.sequence = seq
	return nil
}

func (g *RevocationGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		state, sequence, err := g.snapshot(r.Context())
		if err != nil {
			http.Error(w, "revocation state unavailable", http.StatusServiceUnavailable)
			return
		}
		body, _ := json.Marshal(struct {
			Authority AuthorityGateState
			Sequence  uint64
		}{state, sequence})
		w.Header().Set(HeaderGateSignature, GateSignature(g.gate.cfg.OwnKeys.TokenKey, body))
		_, _ = w.Write(body)
		return
	}
	if r.Method != http.MethodPut {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil || len(body) >= 4<<20 || VerifyGateSignature(g.gate.cfg.OwnKeys.TokenKey, body, r.Header.Get(HeaderGateSignature)) != nil {
		http.Error(w, "invalid revocation proof", 403)
		return
	}
	var u RevocationUpdate
	if json.Unmarshal(body, &u) != nil {
		http.Error(w, "invalid revocation update", 400)
		return
	}
	if err = g.gate.Guard(r.Context(), func() error { return g.update(u) }); err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	state, sequence, err := g.snapshot(r.Context())
	if err != nil {
		http.Error(w, "revocation state unavailable", http.StatusServiceUnavailable)
		return
	}
	reply, _ := json.Marshal(struct {
		Authority AuthorityGateState
		Sequence  uint64
	}{state, sequence})
	w.Header().Set(HeaderGateSignature, GateSignature(g.gate.cfg.OwnKeys.TokenKey, reply))
	_, _ = w.Write(reply)
}

func (g *RevocationGate) Guard(ctx context.Context, fn func() error) error {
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

// InstallRevocations first reads an authenticated cursor, then installs only
// newer events. Success means the target persisted and acknowledged the table.
func InstallRevocations(ctx context.Context, client *http.Client, endpoint string, keys NodeKeys, state AuthorityGateState, entries []CredentialRevocation) error {
	call := func(method string, body []byte) (uint64, error) {
		r, err := http.NewRequestWithContext(ctx, method, endpoint+"/v1/authority/revocations", bytes.NewReader(body))
		if err != nil {
			return 0, err
		}
		r.Header.Set(HeaderGateSignature, GateSignature(keys.TokenKey, body))
		resp, err := client.Do(r)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 0, errors.New("revocation update not acknowledged")
		}
		v, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
		if err != nil {
			return 0, err
		}
		if err = VerifyGateSignature(keys.TokenKey, v, resp.Header.Get(HeaderGateSignature)); err != nil {
			return 0, err
		}
		var ack struct {
			Authority AuthorityGateState
			Sequence  uint64
		}
		if json.Unmarshal(v, &ack) != nil || ack.Authority != state {
			return 0, errors.New("revocation acknowledgement generation mismatch")
		}
		return ack.Sequence, nil
	}
	since, err := call(http.MethodGet, nil)
	if err != nil {
		return err
	}
	var pending []CredentialRevocation
	for _, e := range entries {
		if e.Sequence > since {
			pending = append(pending, e)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	body, err := json.Marshal(RevocationUpdate{state, since, pending})
	if err != nil {
		return err
	}
	seq, err := call(http.MethodPut, body)
	if err != nil {
		return err
	}
	if seq != pending[len(pending)-1].Sequence {
		return errors.New("revocation acknowledgement cursor mismatch")
	}
	return nil
}
