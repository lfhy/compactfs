package replica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

const eventualTestSecret = "0123456789abcdef0123456789abcdef"

type eventualRPCFixture struct {
	home       *HomeEngine
	config     meta.HomeConfig
	outbox     *meta.Outbox
	target     meta.Engine
	receiver   *EventualReceiver
	rpc        *cluster.RPCServer
	server     *httptest.Server
	listener   net.Listener
	address    string
	targetPath string
}

type eventualDurabilityEngine struct {
	meta.Engine
	failSync atomic.Bool
}

func (e *eventualDurabilityEngine) Sync(ctx context.Context) error {
	if e.failSync.Load() {
		return errors.New("injected replica durability failure")
	}
	return e.Engine.(meta.Syncer).Sync(ctx)
}

func newEventualRPCFixture(t *testing.T, offline bool, wrap func(cluster.RPCHandler) cluster.RPCHandler) *eventualRPCFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	f := &eventualRPCFixture{config: meta.HomeConfig{Domain: "namespace", HomeIncarnation: "home-v1", HomeEpoch: "epoch-a"}, targetPath: filepath.Join(root, "target")}
	base, err := meta.Open(meta.Options{Path: filepath.Join(root, "home"), Engine: meta.EngineNative, SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	f.home, err = NewHomeEngine(ctx, base, f.config)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	f.outbox, err = meta.NewOutbox(f.home.Base(), f.config.Domain)
	if err != nil {
		t.Fatal(err)
	}
	f.target, err = meta.Open(meta.Options{Path: f.targetPath, Engine: meta.EngineNative, SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	f.target = &eventualDurabilityEngine{Engine: f.target}
	f.receiver, err = NewEventualReceiver(ctx, EventualReceiverConfig{Engine: f.target, ReplicaID: "replica-b", Home: f.config, SourcePrincipal: "home-a"})
	if err != nil {
		t.Fatal(err)
	}
	handler := f.receiver.HandleRPC
	if wrap != nil {
		handler = wrap(handler)
	}
	f.rpc, err = cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "eventual-test", NodeID: "meta-b", MaxMessageBytes: EventualRPCMessageBytes, Handler: handler, Keys: map[string]cluster.Identity{
		"source":  {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}},
		"foreign": {Principal: "foreign-home", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}},
		"client":  {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"client"}},
		"scoped":  {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}, NamespaceID: "tenant"},
		"mixed":   {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta", "client"}},
		"admin":   {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta", "admin"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	f.listener, err = net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f.address = f.listener.Addr().String()
	if offline {
		_ = f.listener.Close()
		f.listener = nil
	} else {
		f.start(t)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.rpc.Close(ctx); err != nil {
			t.Error(err)
		}
		if f.server != nil {
			f.server.Close()
		}
		_ = f.receiver.Close()
		if err := f.target.Close(); err != nil {
			t.Error(err)
		}
		if err := f.home.Close(); err != nil {
			t.Error(err)
		}
	})
	return f
}

func (f *eventualRPCFixture) start(t *testing.T) {
	t.Helper()
	if f.listener == nil {
		var err error
		f.listener, err = net.Listen("tcp", f.address)
		if err != nil {
			t.Fatal(err)
		}
	}
	f.server = httptest.NewUnstartedServer(f.rpc)
	_ = f.server.Listener.Close()
	f.server.Listener = f.listener
	f.server.Start()
}

func (f *eventualRPCFixture) sender(t *testing.T) *EventualSender {
	t.Helper()
	sender, err := NewEventualSender(EventualSenderConfig{Outbox: f.outbox, Home: f.config, ReplicaID: "replica-b", Endpoint: "http://" + f.address, RPC: cluster.RPCClientConfig{ClusterID: "eventual-test", NodeID: "meta-b", AccessKeyID: "source", SecretAccessKey: eventualTestSecret}, Timeout: 250 * time.Millisecond, RetryInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	return sender
}

func (f *eventualRPCFixture) append(t *testing.T, key, value string) {
	t.Helper()
	if err := f.home.Update(context.Background(), func(tx meta.Tx) error { return tx.Put([]byte("test-values"), []byte(key), []byte(value)) }); err != nil {
		t.Fatal(err)
	}
}

func eventualAssertValue(t *testing.T, engine meta.Engine, key, want string) {
	t.Helper()
	if err := engine.View(context.Background(), func(tx meta.ReadTx) error {
		value, err := tx.Get([]byte("test-values"), []byte(key))
		if err != nil || string(value) != want {
			return fmt.Errorf("metadata %q=%q, %v; want %q", key, value, err, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestEventualSenderOfflineRunCatchUpAndDurableReopen(t *testing.T) {
	f := newEventualRPCFixture(t, true, nil)
	sender := f.sender(t)
	// Construction does not dial. Local commits succeed while the peer is
	// unavailable, and the first delivery failure cannot advance its cursor.
	f.append(t, "one", "first")
	f.append(t, "two", "second")
	if progress, err := sender.ReplicateOnce(context.Background()); err == nil || progress {
		t.Fatalf("offline peer: progress=%t error=%v", progress, err)
	}
	if cursor, err := f.outbox.AckCursor(context.Background(), "replica-b"); err != nil || cursor != 0 {
		t.Fatalf("offline cursor=%d error=%v", cursor, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- sender.Run(ctx) }()
	f.start(t)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		cursor, err := f.outbox.AckCursor(ctx, "replica-b")
		if err != nil {
			t.Fatal(err)
		}
		if cursor == 2 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("sender stopped before catch-up: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run cancellation=%v", err)
	}
	if err := sender.Close(); err != nil {
		t.Fatal(err)
	}
	// The sender borrows source storage; closing it leaves Home usable.
	f.append(t, "three", "third")
	if err := f.receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.target.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	f.target, err = meta.Open(meta.Options{Path: f.targetPath, Engine: meta.EngineNative, SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	eventualAssertValue(t, f.target, "one", "first")
	eventualAssertValue(t, f.target, "two", "second")
	position, err := meta.ReadMutationPosition(context.Background(), f.target, f.config.Domain)
	if err != nil || position.Sequence != 2 || position.HomeEpoch != f.config.HomeEpoch || position.HomeIncarnation != f.config.HomeIncarnation {
		t.Fatalf("reopened position=%+v error=%v", position, err)
	}
}

func TestEventualSenderRetriesExactEventAfterLostResponse(t *testing.T) {
	var calls atomic.Uint64
	var seenMu sync.Mutex
	var seen []meta.MutationEvent
	f := newEventualRPCFixture(t, false, func(next cluster.RPCHandler) cluster.RPCHandler {
		return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			result, err := next(ctx, p, method, raw)
			if method == "eventual.apply" && err == nil {
				var event meta.MutationEvent
				if err := json.Unmarshal(raw, &event); err != nil {
					return nil, err
				}
				seenMu.Lock()
				seen = append(seen, event)
				seenMu.Unlock()
				if calls.Add(1) == 1 {
					<-ctx.Done() // Native commit is durable; its response is lost.
					return nil, ctx.Err()
				}
			}
			return result, err
		}
	})
	f.append(t, "once", "durable")
	sender := f.sender(t)
	if progress, err := sender.ReplicateOnce(context.Background()); err == nil || progress {
		t.Fatalf("lost response: progress=%t error=%v", progress, err)
	}
	if cursor, err := f.outbox.AckCursor(context.Background(), "replica-b"); err != nil || cursor != 0 {
		t.Fatalf("unknown result advanced cursor=%d error=%v", cursor, err)
	}
	if sequence, err := meta.ReadMutationSequence(context.Background(), f.target, f.config.Domain); err != nil || sequence != 1 {
		t.Fatalf("lost response discarded durable apply: sequence=%d error=%v", sequence, err)
	}
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	seenMu.Lock()
	defer seenMu.Unlock()
	if len(seen) != 2 || seen[0].ID != seen[1].ID || seen[0].Hash != seen[1].Hash || string(seen[0].Payload) != string(seen[1].Payload) {
		t.Fatalf("retry did not preserve immutable event: %+v", seen)
	}
	eventualAssertValue(t, f.target, "once", "durable")
}

func TestEventualReceiverDeniesForeignPrincipalRoleScopeAndHome(t *testing.T) {
	f := newEventualRPCFixture(t, false, nil)
	f.append(t, "allowed", "value")
	events, err := f.outbox.Read(context.Background(), 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, changed := range []string{"principal", "role", "scope", "mixed-role", "admin-role", "domain", "incarnation", "epoch"} {
		t.Run(changed, func(t *testing.T) {
			key := "source"
			event := events[0]
			switch changed {
			case "principal":
				key = "foreign"
			case "role":
				key = "client"
			case "scope":
				key = "scoped"
			case "mixed-role":
				key = "mixed"
			case "admin-role":
				key = "admin"
			case "domain":
				event.Domain = "foreign-namespace"
			case "incarnation":
				event.HomeIncarnation = "foreign-home"
			case "epoch":
				event.HomeEpoch = "foreign-epoch"
			}
			client, err := cluster.DialRPC(context.Background(), "http://"+f.address+"/v1/control", cluster.RPCClientConfig{ClusterID: "eventual-test", NodeID: "meta-b", AccessKeyID: key, SecretAccessKey: eventualTestSecret, MaxMessageBytes: EventualRPCMessageBytes})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			for _, method := range []string{"eventual.apply", "eventual.status"} {
				var args any = event
				if method == "eventual.status" {
					args = EventualHome{Domain: event.Domain, HomeIncarnation: event.HomeIncarnation, HomeEpoch: event.HomeEpoch}
				}
				err := client.Call(context.Background(), method, args, nil)
				var rpcError *cluster.RPCError
				if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodePermissionDenied {
					t.Fatalf("%s accepted foreign %s: %v", method, changed, err)
				}
			}
		})
	}
	if sequence, err := meta.ReadMutationSequence(context.Background(), f.target, f.config.Domain); err != nil || sequence != 0 {
		t.Fatalf("denied RPC changed position=%d error=%v", sequence, err)
	}
}

func TestEventualSenderRequiresExactAcknowledgement(t *testing.T) {
	for _, changed := range []string{"event", "hash", "sequence", "replica", "domain", "incarnation", "epoch", "version"} {
		t.Run(changed, func(t *testing.T) {
			var corrupt atomic.Bool
			corrupt.Store(true)
			f := newEventualRPCFixture(t, false, func(next cluster.RPCHandler) cluster.RPCHandler {
				return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
					result, err := next(ctx, p, method, raw)
					if err != nil || method != "eventual.apply" || !corrupt.Swap(false) {
						return result, err
					}
					ack := result.(EventualAck)
					switch changed {
					case "event":
						ack.EventID = "foreign-event"
					case "hash":
						ack.Hash = "00000000000000000000000000000000"
					case "sequence":
						ack.Sequence++
					case "replica":
						ack.ReplicaID = "foreign-replica"
					case "domain":
						ack.Domain = "foreign-domain"
					case "incarnation":
						ack.HomeIncarnation = "foreign-home"
					case "epoch":
						ack.HomeEpoch = "foreign-epoch"
					case "version":
						ack.Version++
					}
					return ack, nil
				}
			})
			f.append(t, "checked", "value")
			sender := f.sender(t)
			if progress, err := sender.ReplicateOnce(context.Background()); !errors.Is(err, ErrEventualAck) || progress {
				t.Fatalf("bad ACK: progress=%t error=%v", progress, err)
			}
			if cursor, err := f.outbox.AckCursor(context.Background(), "replica-b"); err != nil || cursor != 0 {
				t.Fatalf("bad ACK advanced cursor=%d error=%v", cursor, err)
			}
			if err := sender.CatchUp(context.Background()); err != nil {
				t.Fatal(err)
			}
			if cursor, err := f.outbox.AckCursor(context.Background(), "replica-b"); err != nil || cursor != 1 {
				t.Fatalf("exact retry cursor=%d error=%v", cursor, err)
			}
		})
	}
}

func TestEventualSenderCloseCancelsAndJoinsInflightRPC(t *testing.T) {
	applied := make(chan struct{})
	f := newEventualRPCFixture(t, false, func(next cluster.RPCHandler) cluster.RPCHandler {
		return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			result, err := next(ctx, p, method, raw)
			if method == "eventual.apply" && err == nil {
				close(applied)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return result, err
		}
	})
	f.append(t, "close", "value")
	sender := f.sender(t)
	done := make(chan error, 1)
	go func() { _, err := sender.ReplicateOnce(context.Background()); done <- err }()
	select {
	case <-applied:
	case <-time.After(5 * time.Second):
		t.Fatal("RPC did not reach durable apply")
	}
	if err := sender.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil {
		t.Fatal("inflight RPC unexpectedly returned an ACK")
	}
	if _, err := sender.ReplicateOnce(context.Background()); !errors.Is(err, ErrEventualClosed) {
		t.Fatalf("closed sender accepted delivery: %v", err)
	}
	if err := f.receiver.Close(); err != nil {
		t.Fatal(err)
	}
	eventualAssertValue(t, f.target, "close", "value")
}

func TestEventualReceiverNeverAdvertisesFailedDurability(t *testing.T) {
	var engine *eventualDurabilityEngine
	var failOnce atomic.Bool
	failOnce.Store(true)
	f := newEventualRPCFixture(t, false, func(next cluster.RPCHandler) cluster.RPCHandler {
		return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method == "eventual.apply" && failOnce.Swap(false) {
				engine.failSync.Store(true)
			}
			return next(ctx, p, method, raw)
		}
	})
	engine = f.target.(*eventualDurabilityEngine)
	f.append(t, "unsynced", "value")
	sender := f.sender(t)
	if progress, err := sender.ReplicateOnce(context.Background()); err == nil || progress {
		t.Fatalf("failed Sync returned ACK: progress=%t error=%v", progress, err)
	}
	// The transaction is visible to native reads but remains unacknowledged.
	if sequence, err := meta.ReadMutationSequence(context.Background(), f.target, f.config.Domain); err != nil || sequence != 1 {
		t.Fatalf("test did not reach uncertain committed state: sequence=%d error=%v", sequence, err)
	}
	client, err := cluster.DialRPC(context.Background(), "http://"+f.address+"/v1/control", cluster.RPCClientConfig{ClusterID: "eventual-test", NodeID: "meta-b", AccessKeyID: "source", SecretAccessKey: eventualTestSecret, MaxMessageBytes: EventualRPCMessageBytes})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var status EventualStatus
	err = client.Call(context.Background(), "eventual.status", eventualHome(f.config), &status)
	var rpcError *cluster.RPCError
	if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodeUnavailable || status.Sequence != 0 {
		t.Fatalf("uncertain position advertised: status=%+v error=%v", status, err)
	}
	if cursor, err := f.outbox.AckCursor(context.Background(), "replica-b"); err != nil || cursor != 0 {
		t.Fatalf("failed durability advanced cursor=%d error=%v", cursor, err)
	}
	engine.failSync.Store(false)
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cursor, err := f.outbox.AckCursor(context.Background(), "replica-b"); err != nil || cursor != 1 {
		t.Fatalf("durable retry cursor=%d error=%v", cursor, err)
	}
}

func TestEventualSenderDetectsPeerIdentityAndCursorRegressionWhenIdle(t *testing.T) {
	for _, changed := range []string{"cursor", "ahead", "replica", "domain", "incarnation", "epoch", "version"} {
		t.Run(changed, func(t *testing.T) {
			var corrupt atomic.Bool
			f := newEventualRPCFixture(t, false, func(next cluster.RPCHandler) cluster.RPCHandler {
				return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
					result, err := next(ctx, p, method, raw)
					if err != nil || method != "eventual.status" || !corrupt.Load() {
						return result, err
					}
					status := result.(EventualStatus)
					switch changed {
					case "cursor":
						status.Sequence = 0
					case "ahead":
						status.Sequence++
					case "replica":
						status.ReplicaID = "foreign-replica"
					case "domain":
						status.Domain = "foreign-domain"
					case "incarnation":
						status.HomeIncarnation = "foreign-home"
					case "epoch":
						status.HomeEpoch = "foreign-epoch"
					case "version":
						status.Version++
					}
					return status, nil
				}
			})
			f.append(t, "one", "value")
			sender := f.sender(t)
			if err := sender.CatchUp(context.Background()); err != nil {
				t.Fatal(err)
			}
			corrupt.Store(true)
			err := sender.CatchUp(context.Background())
			want := ErrEventualIdentity
			if changed == "cursor" {
				want = meta.ErrMutationSnapshot
			} else if changed == "ahead" {
				want = meta.ErrMutationEventConflict
			}
			if !errors.Is(err, want) {
				t.Fatalf("idle peer %s accepted: %v; want %v", changed, err, want)
			}
		})
	}
}

func TestEventualReceiverCloseRejectsFurtherRPCAndBorrowsEngine(t *testing.T) {
	f := newEventualRPCFixture(t, false, nil)
	if err := f.receiver.Close(); err != nil {
		t.Fatal(err)
	}
	principal := cluster.Principal{ID: "home-a", Roles: []string{"meta"}}
	raw, err := json.Marshal(eventualHome(f.config))
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		_, err := f.receiver.HandleRPC(context.Background(), principal, "eventual.status", raw)
		var rpcError *cluster.RPCError
		if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodeUnavailable {
			t.Fatalf("closed receiver accepted RPC: %v", err)
		}
	}
	if err := f.target.View(context.Background(), func(meta.ReadTx) error { return nil }); err != nil {
		t.Fatalf("receiver closed borrowed engine: %v", err)
	}
}

func TestEventualSenderRejectsInvalidRPCTimeoutsBeforeRun(t *testing.T) {
	f := newEventualRPCFixture(t, true, nil)
	for _, field := range []string{"handshake", "write", "ping"} {
		t.Run(field, func(t *testing.T) {
			config := EventualSenderConfig{Outbox: f.outbox, Home: f.config, ReplicaID: "replica-b", Endpoint: "http://" + f.address, RPC: cluster.RPCClientConfig{ClusterID: "eventual-test", NodeID: "meta-b", AccessKeyID: "source", SecretAccessKey: eventualTestSecret}}
			switch field {
			case "handshake":
				config.RPC.HandshakeTimeout = -time.Second
			case "write":
				config.RPC.WriteTimeout = -time.Second
			case "ping":
				config.RPC.PingInterval = -time.Second
			}
			if sender, err := NewEventualSender(config); err == nil {
				_ = sender.Close()
				t.Fatal("invalid RPC config would retry forever in Run")
			}
		})
	}
}
