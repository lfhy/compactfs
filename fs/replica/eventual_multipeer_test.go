package replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

// The retention unit tests cannot prove that independent authenticated delivery
// loops keep separate durable ACKs. Exercise both actual streams and reopen all
// three databases before delivering a new tail over fresh connections.
func TestEventualMultiPeerOfflineRetentionAndDurableRestart(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "multi-home", HomeEpoch: "epoch-1"}
			options := meta.Options{Path: filepath.Join(root, "home"), Engine: kind}
			var home *HomeEngine
			var outbox *meta.Outbox
			openHome := func() {
				t.Helper()
				base, err := meta.Open(options)
				if err != nil {
					t.Fatal(err)
				}
				home, err = NewHomeEngine(ctx, base, config)
				if err != nil {
					_ = base.Close()
					t.Fatal(err)
				}
				outbox, err = meta.NewOutbox(home.Base(), config.Domain)
				if err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() {
				if home != nil {
					if err := home.Close(); err != nil {
						t.Error(err)
					}
				}
			})
			openHome()
			a := newEventualMultiPeer(t, kind, filepath.Join(root, "a"), "a", config)
			b := newEventualMultiPeer(t, kind, filepath.Join(root, "b"), "b", config)
			a.start(t)
			stopA := runEventualMultiSender(t, outbox, config, a)
			stopB := runEventualMultiSender(t, outbox, config, b)

			// B has no listener. Its delivery retry loop is running while every
			// local mutation must independently complete its durable boundary.
			write := func(fn func(meta.Tx) error) {
				t.Helper()
				commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := home.Update(commitCtx, fn); err != nil {
					t.Fatalf("Home commit while peer unavailable: %v", err)
				}
			}
			write(func(tx meta.Tx) error {
				if err := tx.Put([]byte("multi-values"), []byte("alpha"), []byte("initial")); err != nil {
					return err
				}
				return tx.Put([]byte("multi-values"), []byte("removed"), []byte("temporary"))
			})
			write(func(tx meta.Tx) error {
				if err := tx.Put([]byte("multi-values"), []byte("alpha"), []byte{0, 0xff, 3, 0}); err != nil {
					return err
				}
				return tx.Put([]byte("multi-values"), []byte("beta"), []byte("retained"))
			})
			write(func(tx meta.Tx) error {
				if err := tx.Delete([]byte("multi-values"), []byte("removed")); err != nil {
					return err
				}
				return tx.Put([]byte("multi-values"), []byte("gamma"), []byte("third"))
			})
			want := map[string][]byte{"alpha": {0, 0xff, 3, 0}, "beta": []byte("retained"), "gamma": []byte("third")}
			assertEventualMultiValues(t, home, want)
			waitEventualMultiACK(t, outbox, "a", 3)
			if ack, err := outbox.AckCursor(ctx, "b"); err != nil || ack != 0 {
				t.Fatalf("offline peer ACK=%d error=%v; want zero", ack, err)
			}
			assertEventualMultiReplica(t, a.engine, config, 3, want)
			before, err := outbox.State(ctx)
			if err != nil || before.Head != 3 || before.TrimmedThrough != 0 || before.Bytes == 0 {
				t.Fatalf("offline retention=%+v error=%v", before, err)
			}
			peers := []string{"a", "b"}
			if _, err := outbox.Prune(ctx, 3, peers, 10); !errors.Is(err, meta.ErrMutationEventOrder) {
				t.Fatalf("pruned before complete peer set ACKed: %v", err)
			}
			if after, err := outbox.State(ctx); err != nil || after != before {
				t.Fatalf("rejected prune changed retention: before=%+v after=%+v error=%v", before, after, err)
			}
			if events, err := outbox.Read(ctx, 0, 10); err != nil || len(events) != 3 {
				t.Fatalf("offline peer lost replay events: events=%d error=%v", len(events), err)
			}

			b.start(t)
			waitEventualMultiACK(t, outbox, "b", 3)
			assertEventualMultiReplica(t, b.engine, config, 3, want)
			prune := func(sequence uint64) {
				t.Helper()
				through, err := outbox.Prune(ctx, sequence, peers, 10)
				if err != nil || through != sequence {
					t.Fatalf("complete peer prune=%d error=%v; want %d", through, err, sequence)
				}
				if state, err := outbox.State(ctx); err != nil || state.Head != sequence || state.TrimmedThrough != sequence || state.Bytes != 0 {
					t.Fatalf("complete peer retention=%+v error=%v", state, err)
				}
			}
			prune(3)
			stopA()
			stopB()
			a.close(t)
			b.close(t)
			if err := home.Close(); err != nil {
				t.Fatal(err)
			}
			openHome()
			a.open(t)
			b.open(t)
			assertEventualMultiValues(t, home, want)
			for _, peer := range []*eventualMultiPeer{a, b} {
				if ack, err := outbox.AckCursor(ctx, peer.id); err != nil || ack != 3 {
					t.Fatalf("reopened %s ACK=%d error=%v", peer.id, ack, err)
				}
				assertEventualMultiReplica(t, peer.engine, config, 3, want)
				peer.start(t)
			}
			stopA = runEventualMultiSender(t, outbox, config, a)
			stopB = runEventualMultiSender(t, outbox, config, b)
			write(func(tx meta.Tx) error {
				if err := tx.Delete([]byte("multi-values"), []byte("beta")); err != nil {
					return err
				}
				if err := tx.Put([]byte("multi-values"), []byte("alpha"), []byte("after-restart")); err != nil {
					return err
				}
				return tx.Put([]byte("multi-values"), []byte("delta"), []byte("new-tail"))
			})
			delete(want, "beta")
			want["alpha"], want["delta"] = []byte("after-restart"), []byte("new-tail")
			for _, peer := range []*eventualMultiPeer{a, b} {
				waitEventualMultiACK(t, outbox, peer.id, 4)
				assertEventualMultiReplica(t, peer.engine, config, 4, want)
			}
			prune(4)
			stopA()
			stopB()
			t.Log("two authenticated peers: offline ACK held at 0, complete-set retention rejected early prune, both caught up and persisted sequence 3, then resumed S+1=4 after all databases reopened")
		})
	}
}

type eventualMultiPeer struct {
	id, address string
	options     meta.Options
	config      meta.HomeConfig
	engine      meta.Engine
	receiver    *EventualReceiver
	rpc         *cluster.RPCServer
	server      *httptest.Server
}

func newEventualMultiPeer(t *testing.T, kind, path, id string, config meta.HomeConfig) *eventualMultiPeer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	p := &eventualMultiPeer{id: id, address: address, options: meta.Options{Path: path, Engine: kind}, config: config}
	t.Cleanup(func() { p.close(t) })
	p.open(t)
	return p
}

func (p *eventualMultiPeer) open(t *testing.T) {
	t.Helper()
	var err error
	p.engine, err = meta.Open(p.options)
	if err != nil {
		t.Fatal(err)
	}
	p.receiver, err = NewEventualReceiver(context.Background(), EventualReceiverConfig{Engine: p.engine, ReplicaID: p.id, Home: p.config, SourcePrincipal: "home"})
	if err != nil {
		t.Fatal(err)
	}
	p.rpc, err = cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "eventual-multi", NodeID: p.id, MaxMessageBytes: EventualRPCMessageBytes, Handler: p.receiver.HandleRPC, Keys: map[string]cluster.Identity{"source": {Principal: "home", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}}}})
	if err != nil {
		t.Fatal(err)
	}
}

func (p *eventualMultiPeer) start(t *testing.T) {
	t.Helper()
	listener, err := net.Listen("tcp", p.address)
	if err != nil {
		t.Fatal(err)
	}
	p.server = httptest.NewUnstartedServer(p.rpc)
	_ = p.server.Listener.Close()
	p.server.Listener = listener
	p.server.Start()
}

func (p *eventualMultiPeer) close(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if p.rpc != nil {
		if err := p.rpc.Close(ctx); err != nil {
			t.Error(err)
		}
		p.rpc = nil
	}
	if p.server != nil {
		p.server.Close()
		p.server = nil
	}
	if p.receiver != nil {
		if err := p.receiver.Close(); err != nil {
			t.Error(err)
		}
		p.receiver = nil
	}
	if p.engine != nil {
		if err := p.engine.Close(); err != nil {
			t.Error(err)
		}
		p.engine = nil
	}
}

func runEventualMultiSender(t *testing.T, outbox *meta.Outbox, config meta.HomeConfig, peer *eventualMultiPeer) func() {
	t.Helper()
	sender, err := NewEventualSender(EventualSenderConfig{Outbox: outbox, Home: config, ReplicaID: peer.id, Endpoint: "http://" + peer.address, RPC: cluster.RPCClientConfig{ClusterID: "eventual-multi", NodeID: peer.id, AccessKeyID: "source", SecretAccessKey: eventualTestSecret}, Timeout: 250 * time.Millisecond, RetryInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sender.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := sender.Close(); err != nil {
				t.Error(err)
			}
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) && !errors.Is(err, ErrEventualClosed) {
					t.Errorf("peer %s sender stopped unexpectedly: %v", peer.id, err)
				}
			case <-time.After(5 * time.Second):
				t.Errorf("peer %s sender did not join", peer.id)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitEventualMultiACK(t *testing.T, outbox *meta.Outbox, id string, want uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		ack, err := outbox.AckCursor(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if ack == want {
			return
		}
		if ack > want {
			t.Fatalf("peer %s ACK=%d exceeded %d", id, ack, want)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("peer %s ACK=%d; want %d: %v", id, ack, want, ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func assertEventualMultiReplica(t *testing.T, engine meta.Engine, config meta.HomeConfig, sequence uint64, values map[string][]byte) {
	t.Helper()
	position, err := meta.ReadMutationPosition(context.Background(), engine, config.Domain)
	want := meta.MutationPosition{HomeIncarnation: config.HomeIncarnation, HomeEpoch: config.HomeEpoch, Sequence: sequence}
	if err != nil || position != want {
		t.Fatalf("replica position=%+v error=%v; want %+v", position, err, want)
	}
	assertEventualMultiValues(t, engine, values)
}

func assertEventualMultiValues(t *testing.T, engine meta.Engine, want map[string][]byte) {
	t.Helper()
	if err := engine.View(context.Background(), func(tx meta.ReadTx) error {
		seen := 0
		if err := tx.ForEach([]byte("multi-values"), nil, func(key, value []byte) error {
			expected, exists := want[string(key)]
			if !exists || !bytes.Equal(expected, value) {
				return fmt.Errorf("business key %q=%x; expected=%x exists=%t", key, value, expected, exists)
			}
			seen++
			return nil
		}); err != nil {
			return err
		}
		if seen != len(want) {
			return fmt.Errorf("business records=%d; want %d", seen, len(want))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
