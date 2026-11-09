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
	sequence   uint64
	entries    map[string]CredentialRevocation
}

var revocationBucket = []byte("credential-revisions-v1")

func OpenRevocationGate(path string, gate *PersistentGate) (*RevocationGate, error) {
	if gate == nil || path == "" {
		return nil, errors.New("revocation database and authority gate required")
	}
	g := &RevocationGate{path: path, gate: gate, entries: map[string]CredentialRevocation{}}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(revocationBucket)
		if err != nil {
			return err
		}
		return b.ForEach(func(k, v []byte) error {
			var r CredentialRevocation
			if json.Unmarshal(v, &r) != nil || r.AK != string(k) || r.Sequence == 0 || r.Revision == 0 {
				return errors.New("corrupt credential revocation database")
			}
			g.entries[r.AK] = r
			if r.Sequence > g.sequence {
				g.sequence = r.Sequence
			}
			return nil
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

func (g *RevocationGate) Sequence() uint64 { g.mu.RLock(); defer g.mu.RUnlock(); return g.sequence }

func (g *RevocationGate) Update(u RevocationUpdate) error {
	g.operations.Lock()
	defer g.operations.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	if u.Authority != g.gate.State() || u.Since != g.sequence || len(u.Entries) > 10000 {
		return Error(CodeConflict, "revocation generation or cursor mismatch")
	}
	seq := g.sequence
	for _, r := range u.Entries {
		if r.Sequence <= seq || r.AK == "" || len(r.AK) > 256 || r.Revision == 0 {
			return Error(CodeInvalidArgument, "invalid revocation sequence")
		}
		if old, ok := g.entries[r.AK]; ok && r.Revision < old.Revision {
			return Error(CodePermissionDenied, "credential revision cannot regress")
		}
		seq = r.Sequence
	}
	db, err := bolt.Open(g.path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(revocationBucket)
		for _, r := range u.Entries {
			v, err := json.Marshal(r)
			if err != nil {
				return err
			}
			if err = b.Put([]byte(r.AK), v); err != nil {
				return err
			}
		}
		return nil
	})
	closeErr := db.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	for _, r := range u.Entries {
		g.entries[r.AK] = r
	}
	g.sequence = seq
	return nil
}

func (g *RevocationGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	state := g.gate.State()
	if r.Method == http.MethodGet {
		body, _ := json.Marshal(struct {
			Authority AuthorityGateState
			Sequence  uint64
		}{state, g.Sequence()})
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
	if err = g.Update(u); err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	reply, _ := json.Marshal(struct {
		Authority AuthorityGateState
		Sequence  uint64
	}{state, g.Sequence()})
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
