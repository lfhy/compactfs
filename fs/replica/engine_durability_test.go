package replica

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

// These fakes only exercise constructor capability selection. They cannot
// prove physical durability; the weighted Authority/Raft/Bolt test covers the
// successful Update ordering and native Sync boundary.
type replicaDurabilityEngine struct {
	*meta.MemoryEngine
	syncs atomic.Int32
}

func (e *replicaDurabilityEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	return ctx.Err()
}

func TestReplicaEngineDurableCommitCapabilityRequiresReachableSyncer(t *testing.T) {
	tests := []struct {
		name    string
		base    func(*testing.T) meta.Engine
		durable bool
		syncs   func(meta.Engine) *atomic.Int32
	}{
		{
			name: "durable base",
			base: func(*testing.T) meta.Engine {
				return &replicaDurabilityEngine{MemoryEngine: meta.NewMemoryEngine()}
			},
			durable: true,
			syncs: func(engine meta.Engine) *atomic.Int32 {
				return &engine.(*replicaDurabilityEngine).syncs
			},
		},
		{
			name: "scope over durable base",
			base: func(t *testing.T) meta.Engine {
				scoped, err := meta.Scope(&replicaDurabilityEngine{MemoryEngine: meta.NewMemoryEngine()}, "tenant")
				if err != nil {
					t.Fatal(err)
				}
				return scoped
			},
			durable: true,
		},
		{
			name:    "unknown base without syncer",
			base:    func(*testing.T) meta.Engine { return meta.NewMemoryEngine() },
			durable: false,
		},
		{
			name: "scope over unknown base without syncer",
			base: func(t *testing.T) meta.Engine {
				scoped, err := meta.Scope(meta.NewMemoryEngine(), "tenant")
				if err != nil {
					t.Fatal(err)
				}
				return scoped
			},
			durable: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			authority, err := clustermeta.Open(clustermeta.Config{
				Directory:          filepath.Join(t.TempDir(), "authority"),
				ClusterID:          "replica-durability",
				NodeID:             "meta",
				PeerNodeID:         "peer",
				Incarnation:        "generation",
				Epoch:              1,
				Role:               clustermeta.Follower,
				ReplicationTimeout: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			base := test.base(t)
			engine, err := NewEngine(base, authority, "namespace")
			if err != nil {
				_ = base.Close()
				_ = authority.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := engine.Close(); err != nil {
					t.Error(err)
				}
				if err := authority.Close(); err != nil {
					t.Error(err)
				}
			})
			if got := engine.DurableReplicatedCommit(); got != test.durable {
				t.Fatalf("durable commit capability=%t want=%t", got, test.durable)
			}
			if err := engine.Update(t.Context(), func(tx meta.Tx) error {
				return tx.Put([]byte("replica-durability"), []byte("key"), []byte("value"))
			}); !errors.Is(err, clustermeta.ErrNotLeader) {
				t.Fatalf("follower update error=%v want ErrNotLeader", err)
			}
			if got := engine.DurableReplicatedCommit(); got != test.durable {
				t.Fatalf("rejected update changed durable commit capability to %t", got)
			}
			if test.syncs != nil {
				if got := test.syncs(base).Load(); got != 0 {
					t.Fatalf("rejected leader update performed %d native syncs", got)
				}
			}
		})
	}
}
