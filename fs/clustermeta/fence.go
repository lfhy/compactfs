package clustermeta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	bolt "go.etcd.io/bbolt"
)

var fenceBucket = []byte("authority-fence-proofs-v1")

type PromoteOptions struct {
	FenceCommand  []string
	OldLeaderID   string
	NewPeerNodeID string
	Incarnation   string
	Epoch         uint64
}
type FenceProof struct {
	ID           string    `json:"id"`
	TransitionID string    `json:"transition_id,omitempty"`
	OldLeaderID  string    `json:"old_leader_id"`
	Command      []string  `json:"command"`
	Started      time.Time `json:"started"`
	Finished     time.Time `json:"finished"`
	Success      bool      `json:"success"`
	OutputHash   string    `json:"output_hash"`
	Output       string    `json:"output"`
	Error        string    `json:"error,omitempty"`
}
type boundedOutput struct {
	bytes.Buffer
	limit int
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	n := len(p)
	if b.Len() < b.limit {
		keep := b.limit - b.Len()
		if keep > len(p) {
			keep = len(p)
		}
		_, _ = b.Buffer.Write(p[:keep])
	}
	return n, nil
}

// Promote performs an actual operator-supplied external fence. Exit zero is
// accepted only from executing that command, never from a user-provided proof
// string. The command's real isolation guarantee remains an operator contract.
// Promotion stays inactive and requires a replacement synchronous peer.
func (a *Authority) Promote(ctx context.Context, opts PromoteOptions) (FenceProof, error) {
	if err := a.acquire(ctx); err != nil {
		return FenceProof{}, err
	}
	defer a.release()
	s := a.Status()
	if s.Role != Follower || opts.OldLeaderID != s.PeerNodeID || len(opts.FenceCommand) == 0 || opts.FenceCommand[0] == "" {
		return FenceProof{}, ErrFenceRequired
	}
	if opts.Epoch <= s.Epoch || opts.Incarnation == "" || opts.Incarnation == s.Incarnation || opts.NewPeerNodeID == "" || opts.NewPeerNodeID == s.NodeID {
		return FenceProof{}, errors.New("promotion requires a higher epoch, new incarnation and distinct replacement peer")
	}
	// Reject shell command strings: the executable and every argument are
	// separate fields. An explicitly supplied shell executable is also refused.
	switch filepath.Base(opts.FenceCommand[0]) {
	case "sh", "bash", "dash", "zsh", "fish", "cmd", "powershell", "true", "echo":
		return FenceProof{}, ErrFenceRequired
	}
	id, err := cluster.NewSecret()
	if err != nil {
		return FenceProof{}, err
	}
	proof := FenceProof{ID: id, OldLeaderID: opts.OldLeaderID, Command: append([]string(nil), opts.FenceCommand...), Started: time.Now().UTC()}
	transition := FailoverTransition{ID: id, ClusterID: s.ClusterID, ReplicaID: s.NodeID, OldLeaderID: opts.OldLeaderID, NewPeerID: opts.NewPeerNodeID, Epoch: opts.Epoch, Incarnation: opts.Incarnation, FenceID: id}
	if planned, ok := ctx.Value(failoverContextKey{}).(FailoverTransition); ok {
		if planned.ID == "" || planned.ClusterID != s.ClusterID || planned.ReplicaID != s.NodeID || planned.OldLeaderID != opts.OldLeaderID || planned.NewPeerID != opts.NewPeerNodeID || planned.Epoch != opts.Epoch || planned.Incarnation != opts.Incarnation {
			return FenceProof{}, ErrDiverged
		}
		transition = planned
		transition.FenceID = id
	}
	proof.TransitionID = transition.ID
	output := &boundedOutput{limit: 64 << 10}
	command := exec.CommandContext(ctx, opts.FenceCommand[0], opts.FenceCommand[1:]...)
	command.Env = append(os.Environ(), failoverEnvironment(transition)...)
	command.Stdout = output
	command.Stderr = output
	runErr := command.Run()
	proof.Finished = time.Now().UTC()
	proof.Success = runErr == nil
	sum := sha256.Sum256(output.Bytes())
	proof.OutputHash = hex.EncodeToString(sum[:])
	proof.Output = output.String()
	if runErr != nil {
		proof.Error = runErr.Error()
	}
	body, err := json.Marshal(proof)
	if err != nil {
		return proof, err
	}
	if err = a.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists(fenceBucket)
		if err != nil {
			return err
		}
		return bucket.Put([]byte(proof.ID), body)
	}); err != nil {
		return proof, err
	}
	if runErr != nil {
		return proof, errors.Join(ErrFenceRequired, runErr)
	}
	// A committed follower prefix is retained. A prepared-only suffix could not
	// have been acknowledged to a client; after fencing its sole deciding leader
	// it is safe to record a durable no-op decision, without reusing the sequence.
	for seq := s.Applied + 1; seq <= s.Committed; seq++ {
		e, err := a.getEntry(seq)
		if err != nil {
			return proof, err
		}
		if err = a.applyEntry(ctx, e); err != nil {
			return proof, err
		}
	}
	s = a.Status()
	if s.Last > s.Committed {
		e, err := a.getEntry(s.Last)
		if err != nil {
			return proof, err
		}
		e.Decision = "abort"
		if err = a.storeEntry(e); err != nil {
			return proof, err
		}
		if err = a.applyEntry(ctx, e); err != nil {
			return proof, err
		}
	}
	if err := a.validateWatermarks(ctx); err != nil {
		return proof, err
	}
	s = a.Status()
	s.Role = Leader
	s.PeerNodeID = opts.NewPeerNodeID
	s.Epoch = opts.Epoch
	s.Incarnation = opts.Incarnation
	s.FenceID = proof.ID
	s.Ready = false
	s.Active = false
	if err = a.saveState(s); err != nil {
		return proof, err
	}
	a.mu.Lock()
	a.peer = nil
	a.mu.Unlock()
	return proof, nil
}
func (a *Authority) FenceProof(id string) (FenceProof, error) {
	var proof FenceProof
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(fenceBucket)
		if bucket == nil {
			return ErrFenceRequired
		}
		body := bucket.Get([]byte(id))
		if body == nil {
			return ErrFenceRequired
		}
		return json.Unmarshal(body, &proof)
	})
	return proof, err
}
