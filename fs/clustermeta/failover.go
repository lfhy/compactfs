package clustermeta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

var failoverBucket = []byte("supervisor-transition-v1")

type failoverContextKey struct{}

// WithFailoverTransition passes the durable coordinator identity through a
// composed promotion path. The actual fencer receives this same ID on retries.
func WithFailoverTransition(ctx context.Context, s FailoverTransition) context.Context {
	return context.WithValue(ctx, failoverContextKey{}, s)
}

func failoverEnvironment(s FailoverTransition) []string {
	return []string{"CPFS_FAILOVER_ID=" + s.ID, "CPFS_FAILOVER_CLUSTER=" + s.ClusterID, "CPFS_FAILOVER_REPLICA=" + s.ReplicaID, "CPFS_FAILOVER_OLD_LEADER=" + s.OldLeaderID, "CPFS_FAILOVER_NEW_PEER=" + s.NewPeerID, fmt.Sprintf("CPFS_FAILOVER_EPOCH=%d", s.Epoch), "CPFS_FAILOVER_INCARNATION=" + s.Incarnation, "CPFS_FAILOVER_FENCE_ID=" + s.FenceID}
}

// FailoverTransition is durable before fencing starts. External commands must
// be idempotent for ID: a crash can leave a command's result unknown.
type FailoverTransition struct {
	Version                                          int `json:"version"`
	ID, ClusterID, ReplicaID, OldLeaderID, NewPeerID string
	Epoch                                            uint64
	Incarnation, Phase, FenceID                      string
	FenceCommand, ProvisionCommand                   []string
	FailedSince, Updated                             time.Time
	LastError                                        string
}

// FailoverConfig supervises a locally owned replica. Probe failure only starts
// fencing; it never authorizes leadership by itself. Promote must call the
// existing Authority.Promote path and return its durable executed fence proof.
// StartLeader must use the normal Recover/gate-ACK/Activate startup path.
type FailoverConfig struct {
	StatePath, ClusterID, ReplicaID, OldLeaderID, NewPeerID string
	Epoch                                                   uint64
	FenceCommand, ProvisionCommand                          []string
	FailureTimeout, ProbeInterval, OperationTimeout         time.Duration
	Probe                                                   func(context.Context) error
	StopReplica                                             func(context.Context) error
	Promote                                                 func(context.Context, FailoverTransition) (FenceProof, error)
	StartLeader                                             func(context.Context, FailoverTransition) error
	OnError                                                 func(error)
}

type FailoverController struct {
	cfg   FailoverConfig
	db    *bolt.DB
	mu    sync.Mutex
	state FailoverTransition
}

func validExternalCommand(command []string) bool {
	if len(command) == 0 || command[0] == "" {
		return false
	}
	switch filepath.Base(command[0]) {
	case "sh", "bash", "dash", "zsh", "fish", "cmd", "powershell", "true", "false", "echo":
		return false
	}
	return true
}

func NewFailoverController(cfg FailoverConfig) (*FailoverController, error) {
	if cfg.StatePath == "" || cfg.ClusterID == "" || cfg.ReplicaID == "" || cfg.OldLeaderID == "" || cfg.ReplicaID == cfg.OldLeaderID || cfg.NewPeerID == "" || cfg.NewPeerID == cfg.ReplicaID || cfg.Epoch == 0 || !validExternalCommand(cfg.FenceCommand) || !validExternalCommand(cfg.ProvisionCommand) || cfg.Probe == nil || cfg.StopReplica == nil || cfg.Promote == nil || cfg.StartLeader == nil {
		return nil, errors.New("automatic failover requires complete replica identity, real fencing/provisioning commands and lifecycle hooks")
	}
	if cfg.FailureTimeout == 0 {
		cfg.FailureTimeout = 15 * time.Second
	}
	if cfg.ProbeInterval == 0 {
		cfg.ProbeInterval = time.Second
	}
	if cfg.OperationTimeout == 0 {
		cfg.OperationTimeout = 5 * time.Minute
	}
	if cfg.FailureTimeout < 0 || cfg.ProbeInterval < 0 || cfg.OperationTimeout < 0 {
		return nil, errors.New("positive failover deadlines required")
	}
	if err := utils.MkdirAll(filepath.Dir(cfg.StatePath), 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(cfg.StatePath, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	c := &FailoverController{cfg: cfg, db: db}
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(failoverBucket)
		if err != nil {
			return err
		}
		body := b.Get([]byte("state"))
		if body == nil {
			c.state = FailoverTransition{Version: 1, ClusterID: cfg.ClusterID, ReplicaID: cfg.ReplicaID, OldLeaderID: cfg.OldLeaderID, NewPeerID: cfg.NewPeerID, Epoch: cfg.Epoch + 1, Phase: "monitoring", FenceCommand: append([]string(nil), cfg.FenceCommand...), ProvisionCommand: append([]string(nil), cfg.ProvisionCommand...)}
			if c.state.Epoch == 0 {
				return errors.New("authority epoch exhausted")
			}
			body, err = json.Marshal(c.state)
			if err != nil {
				return err
			}
			return b.Put([]byte("state"), body)
		}
		if err := json.Unmarshal(body, &c.state); err != nil {
			return err
		}
		s := c.state
		if s.Version != 1 || s.ClusterID != cfg.ClusterID || s.ReplicaID != cfg.ReplicaID || s.OldLeaderID != cfg.OldLeaderID || s.NewPeerID != cfg.NewPeerID || !reflect.DeepEqual(s.FenceCommand, cfg.FenceCommand) || !reflect.DeepEqual(s.ProvisionCommand, cfg.ProvisionCommand) {
			return ErrDiverged
		}
		if s.Epoch == 0 || (s.Epoch != cfg.Epoch && (cfg.Epoch == ^uint64(0) || s.Epoch != cfg.Epoch+1)) {
			return ErrDiverged
		}
		switch s.Phase {
		case "monitoring":
			if s.ID != "" || s.Incarnation != "" || s.FenceID != "" || s.Epoch != cfg.Epoch+1 {
				return ErrDiverged
			}
		case "fencing", "provisioning", "starting", "serving":
			if s.ID == "" || s.Incarnation == "" || (s.Phase != "fencing" && s.FenceID == "") {
				return ErrDiverged
			}
		default:
			return errors.New("unknown persisted failover phase")
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := utils.SyncDir(filepath.Dir(cfg.StatePath)); err != nil {
		_ = db.Close()
		return nil, err
	}
	return c, nil
}

func (c *FailoverController) Close() error { return c.db.Close() }
func (c *FailoverController) State() FailoverTransition {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.state
	s.FenceCommand = append([]string(nil), s.FenceCommand...)
	s.ProvisionCommand = append([]string(nil), s.ProvisionCommand...)
	return s
}
func (c *FailoverController) save(s FailoverTransition) error {
	s.Updated = time.Now().UTC()
	body, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if err = c.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(failoverBucket).Put([]byte("state"), body) }); err != nil {
		return err
	}
	c.state = s
	return nil
}

// Step performs at most one phase. Callers serialize Step; the built-in Run
// retries the same persisted phase after failure without choosing a new epoch.
func (c *FailoverController) Step(ctx context.Context) (done bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.state
	defer func() {
		if err != nil {
			s.LastError = err.Error()
			_ = c.save(s)
		}
	}()
	s.LastError = ""
	switch s.Phase {
	case "monitoring":
		if c.cfg.Probe(ctx) == nil {
			if !s.FailedSince.IsZero() {
				s.FailedSince = time.Time{}
				return false, c.save(s)
			}
			return false, nil
		}
		if s.FailedSince.IsZero() {
			s.FailedSince = time.Now().UTC()
			return false, c.save(s)
		}
		if time.Since(s.FailedSince) < c.cfg.FailureTimeout {
			return false, nil
		}
		s.ID, err = cluster.NewSecret()
		if err != nil {
			return false, err
		}
		s.Incarnation, err = cluster.NewSecret()
		if err != nil {
			return false, err
		}
		s.Phase = "fencing"
		return false, c.save(s)
	case "fencing":
		if err = c.cfg.StopReplica(ctx); err != nil {
			return false, err
		}
		var proof FenceProof
		proof, err = c.cfg.Promote(ctx, s)
		if err != nil {
			return false, err
		}
		if !proof.Success || proof.ID == "" || proof.TransitionID != s.ID || proof.OldLeaderID != s.OldLeaderID || !reflect.DeepEqual(proof.Command, s.FenceCommand) {
			return false, ErrFenceRequired
		}
		s.FenceID, s.Phase = proof.ID, "provisioning"
		return false, c.save(s)
	case "provisioning":
		if err = RunFailoverCommand(ctx, s.ProvisionCommand, s); err != nil {
			return false, err
		}
		s.Phase = "starting"
		return false, c.save(s)
	case "starting":
		if err = c.cfg.StartLeader(ctx, s); err != nil {
			return false, err
		}
		s.Phase = "serving"
		return true, c.save(s)
	case "serving":
		if err = c.cfg.StartLeader(ctx, s); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, ErrDiverged
}

func (c *FailoverController) Run(ctx context.Context) error {
	for {
		step, stop := context.WithTimeout(ctx, c.cfg.OperationTimeout)
		done, err := c.Step(step)
		stop()
		if done {
			return err
		}
		if err != nil {
			if c.cfg.OnError != nil {
				c.cfg.OnError(err)
			}
			if errors.Is(err, ErrDiverged) {
				return err
			}
		}
		tick := time.NewTimer(c.cfg.ProbeInterval)
		select {
		case <-ctx.Done():
			tick.Stop()
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// RunFailoverCommand executes an argv array without a shell. Provisioners see
// the same persisted transition ID after crashes and must reconcile idempotently.
func RunFailoverCommand(ctx context.Context, argv []string, s FailoverTransition) error {
	if !validExternalCommand(argv) {
		return ErrFenceRequired
	}
	command := exec.CommandContext(ctx, argv[0], argv[1:]...)
	command.Env = append(os.Environ(), failoverEnvironment(s)...)
	output := &boundedOutput{limit: 64 << 10}
	command.Stdout = output
	command.Stderr = output
	if err := command.Run(); err != nil {
		return fmt.Errorf("failover provision: %w: %s", err, output.String())
	}
	return nil
}

// ReadFenceProof opens a stopped authority's durable audit record read-only.
func ReadFenceProof(directory, id string) (FenceProof, error) {
	var proof FenceProof
	db, err := bolt.Open(filepath.Join(directory, filename), 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		return proof, err
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(fenceBucket)
		if b == nil {
			return ErrFenceRequired
		}
		body := b.Get([]byte(id))
		if body == nil {
			return ErrFenceRequired
		}
		return json.Unmarshal(body, &proof)
	})
	return proof, err
}
