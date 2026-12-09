//go:build linux

package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

type eventualSnapshotRPCFixture struct {
	home       *HomeEngine
	config     meta.HomeConfig
	outbox     *meta.Outbox
	sourceSync *eventualDurabilityEngine
	store      *ReplicaStore
	receiver   *EventualReceiver
	rpc        *cluster.RPCServer
	server     *httptest.Server
	options    meta.Options
	captures   atomic.Int64
	closes     atomic.Int64
}

func newEventualSnapshotRPCFixture(t *testing.T, wrap func(cluster.RPCHandler) cluster.RPCHandler) *eventualSnapshotRPCFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	f := &eventualSnapshotRPCFixture{config: meta.HomeConfig{Domain: "namespace", HomeIncarnation: "home-v1", HomeEpoch: "epoch-a"}}
	base, err := meta.Open(meta.Options{Path: filepath.Join(root, "home"), Engine: meta.EngineNative, SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	f.home, err = NewHomeEngine(ctx, base, f.config)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	f.sourceSync = &eventualDurabilityEngine{Engine: f.home.Base()}
	f.outbox, err = meta.NewOutbox(f.sourceSync, f.config.Domain)
	if err != nil {
		t.Fatal(err)
	}
	f.options = meta.Options{Path: filepath.Join(root, "target"), Engine: meta.EngineNative, SyncPolicy: meta.SyncAlways}
	f.store, err = OpenReplicaStore(ctx, ReplicaStoreConfig{Options: f.options, Home: f.config})
	if err != nil {
		t.Fatal(err)
	}
	f.receiver, err = NewEventualReceiver(ctx, EventualReceiverConfig{Engine: f.store, ReplicaID: "replica-b", Home: f.config, SourcePrincipal: "home-a", Snapshot: &EventualSnapshotReceiverConfig{Store: f.store, Directory: root}})
	if err != nil {
		t.Fatal(err)
	}
	handler := f.receiver.HandleRPC
	if wrap != nil {
		handler = wrap(handler)
	}
	f.rpc, err = cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "eventual-snapshot-test", NodeID: "meta-b", MaxMessageBytes: EventualRPCMessageBytes, Handler: handler, Keys: map[string]cluster.Identity{
		"source":  {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}},
		"foreign": {Principal: "other-home", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}},
		"client":  {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"client"}},
		"scoped":  {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}, NamespaceID: "tenant"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	f.server = httptest.NewServer(f.rpc)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.rpc.Close(ctx); err != nil {
			t.Error(err)
		}
		f.server.Close()
		if err := f.receiver.Close(); err != nil {
			t.Error(err)
		}
		if err := f.store.Close(); err != nil {
			t.Error(err)
		}
		if err := f.home.Close(); err != nil {
			t.Error(err)
		}
	})
	return f
}

func (f *eventualSnapshotRPCFixture) append(t *testing.T, key, value string) {
	t.Helper()
	if err := f.home.Update(context.Background(), func(tx meta.Tx) error {
		return tx.Put([]byte("test-values"), []byte(key), []byte(value))
	}); err != nil {
		t.Fatal(err)
	}
}

// A different retained peer authorizes pruning, leaving replica-b without the
// prefix needed for ordinary event replay. No source cursor is invented for b.
func (f *eventualSnapshotRPCFixture) prune(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	events, err := f.outbox.Read(ctx, 0, 100)
	if err != nil || len(events) == 0 {
		t.Fatalf("source events=%d error=%v", len(events), err)
	}
	last := events[len(events)-1]
	if err := f.outbox.Ack(ctx, "retention-peer", last.Sequence, last.Hash); err != nil {
		t.Fatal(err)
	}
	if _, err := f.outbox.Prune(ctx, last.Sequence, []string{"retention-peer"}, 100); err != nil {
		t.Fatal(err)
	}
}

func (f *eventualSnapshotRPCFixture) capture(ctx context.Context) (*EventualSnapshot, error) {
	var stream bytes.Buffer
	info, err := f.home.CaptureMutationSnapshot(ctx, &stream, meta.MutationSnapshotLimits{})
	if err != nil {
		return nil, err
	}
	f.captures.Add(1)
	return &EventualSnapshot{Info: info, Reader: &eventualSnapshotCountReader{Reader: bytes.NewReader(stream.Bytes()), closes: &f.closes}}, nil
}

func (f *eventualSnapshotRPCFixture) sender(t *testing.T, capture func(context.Context) (*EventualSnapshot, error)) *EventualSender {
	t.Helper()
	if capture == nil {
		capture = f.capture
	}
	sender, err := NewEventualSender(EventualSenderConfig{Outbox: f.outbox, Home: f.config, ReplicaID: "replica-b", Endpoint: f.server.URL, RPC: cluster.RPCClientConfig{ClusterID: "eventual-snapshot-test", NodeID: "meta-b", AccessKeyID: "source", SecretAccessKey: eventualTestSecret}, Timeout: time.Second, SnapshotTimeout: 10 * time.Second, RetryInterval: time.Millisecond, CaptureSnapshot: capture})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	return sender
}

type eventualSnapshotCountReader struct {
	io.Reader
	closes *atomic.Int64
}

func (r *eventualSnapshotCountReader) Close() error { r.closes.Add(1); return nil }

func eventualSnapshotAssertCursor(t *testing.T, f *eventualSnapshotRPCFixture, want uint64) {
	t.Helper()
	if cursor, err := f.outbox.AckCursor(context.Background(), "replica-b"); err != nil || cursor != want {
		t.Fatalf("source ACK=%d error=%v; want %d", cursor, err, want)
	}
}

func eventualSnapshotDirect(t *testing.T, f *eventualSnapshotRPCFixture, method string, request any) (any, error) {
	t.Helper()
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	return f.receiver.HandleRPC(context.Background(), cluster.Principal{ID: "home-a", Roles: []string{"meta"}}, method, raw)
}

func eventualSnapshotRequireCode(t *testing.T, err error, want string) {
	t.Helper()
	var remote *cluster.RPCError
	if !errors.As(err, &remote) || string(remote.Code) != want {
		t.Fatalf("error=%v; want RPC code %q", err, want)
	}
}

func TestEventualSnapshotRPCRepairsPrunedBaselineAndReopens(t *testing.T) {
	f := newEventualSnapshotRPCFixture(t, nil)
	f.append(t, "large", string(bytes.Repeat([]byte{0, 1, 2, 0xff}, EventualSnapshotChunkBytes/2+17)))
	f.append(t, "two", "before-snapshot")
	f.prune(t)
	sender := f.sender(t, nil)
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventualSnapshotAssertCursor(t, f, 2)
	if f.captures.Load() != 1 || f.closes.Load() != 1 {
		t.Fatalf("capture/owned-reader close=%d/%d", f.captures.Load(), f.closes.Load())
	}
	info, found, err := meta.ReadMutationSnapshotReceipt(context.Background(), f.store, f.config.Domain)
	if err != nil || !found || info.Sequence != 2 {
		t.Fatalf("installed receipt=%+v found=%t error=%v", info, found, err)
	}
	f.append(t, "three", "after-snapshot")
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventualSnapshotAssertCursor(t, f, 3)
	eventualAssertValue(t, f.store, "two", "before-snapshot")
	eventualAssertValue(t, f.store, "three", "after-snapshot")
	if err := sender.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Close(); err != nil {
		t.Fatal(err)
	}
	f.store, err = OpenReplicaStore(context.Background(), ReplicaStoreConfig{Options: f.options, Home: f.config})
	if err != nil {
		t.Fatal(err)
	}
	eventualAssertValue(t, f.store, "three", "after-snapshot")
	position, err := meta.ReadMutationPosition(context.Background(), f.store, f.config.Domain)
	if err != nil || position.Sequence != 3 {
		t.Fatalf("reopened position=%+v error=%v", position, err)
	}
	receipt, found, err := meta.ReadMutationSnapshotReceipt(context.Background(), f.store, f.config.Domain)
	if err != nil || !found || receipt != info {
		t.Fatalf("reopened receipt=%+v found=%t error=%v", receipt, found, err)
	}
}

func TestEventualSnapshotRPCLostCommitResponseReconcilesReceiptBeforeEvents(t *testing.T) {
	var begins, commits, probes, applies atomic.Int64
	commitInstalled := make(chan struct{})
	f := newEventualSnapshotRPCFixture(t, func(next cluster.RPCHandler) cluster.RPCHandler {
		return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			switch method {
			case "eventual.snapshot.begin":
				begins.Add(1)
			case "eventual.snapshot.receipt":
				probes.Add(1)
			case "eventual.apply":
				applies.Add(1)
			}
			result, err := next(ctx, p, method, raw)
			if method == "eventual.snapshot.commit" && err == nil && commits.Add(1) == 1 {
				close(commitInstalled)
				<-ctx.Done() // Installation is durable, but the exact receipt reply is lost.
				return nil, ctx.Err()
			}
			return result, err
		}
	})
	f.append(t, "one", "baseline")
	f.prune(t)
	sender := f.sender(t, nil)
	sender.config.SnapshotTimeout = 10 * time.Second
	callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resultCh := make(chan struct {
		progress bool
		err      error
	}, 1)
	go func() {
		progress, err := sender.ReplicateOnce(callCtx)
		resultCh <- struct {
			progress bool
			err      error
		}{progress: progress, err: err}
	}()
	select {
	case <-commitInstalled:
	case result := <-resultCh:
		t.Fatalf("lost commit response before durable install: progress=%t error=%v", result.progress, result.err)
	case <-callCtx.Done():
		result := <-resultCh
		t.Fatalf("lost commit response timed out before durable install: progress=%t error=%v", result.progress, result.err)
	}
	result := <-resultCh
	if result.err == nil || result.progress {
		t.Fatalf("lost commit response: progress=%t error=%v", result.progress, result.err)
	}
	eventualSnapshotAssertCursor(t, f, 0)
	eventualAssertValue(t, f.store, "one", "baseline")
	f.append(t, "two", "new-tail")
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventualSnapshotAssertCursor(t, f, 2)
	eventualAssertValue(t, f.store, "two", "new-tail")
	if begins.Load() != 1 || commits.Load() != 1 || probes.Load() != 1 || applies.Load() != 1 || f.captures.Load() != 1 || f.closes.Load() != 1 {
		t.Fatalf("unexpected retry: begin=%d commit=%d probe=%d apply=%d capture=%d close=%d", begins.Load(), commits.Load(), probes.Load(), applies.Load(), f.captures.Load(), f.closes.Load())
	}
}

func TestEventualSnapshotRPCSourceAckSyncFailureDoesNotReinstall(t *testing.T) {
	var f *eventualSnapshotRPCFixture
	var commits atomic.Int64
	f = newEventualSnapshotRPCFixture(t, func(next cluster.RPCHandler) cluster.RPCHandler {
		return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			result, err := next(ctx, p, method, raw)
			if method == "eventual.snapshot.commit" && err == nil {
				commits.Add(1)
				f.sourceSync.failSync.Store(true)
			}
			return result, err
		}
	})
	f.append(t, "one", "baseline")
	f.prune(t)
	sender := f.sender(t, nil)
	if progress, err := sender.ReplicateOnce(context.Background()); err == nil || progress {
		t.Fatalf("failed source ACK Sync: progress=%t error=%v", progress, err)
	}
	eventualAssertValue(t, f.store, "one", "baseline")
	f.sourceSync.failSync.Store(false)
	f.append(t, "two", "new-tail")
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventualSnapshotAssertCursor(t, f, 2)
	eventualAssertValue(t, f.store, "two", "new-tail")
	if commits.Load() != 1 || f.captures.Load() != 1 || f.closes.Load() != 1 {
		t.Fatalf("ACK retry reinstalled baseline: commit=%d capture=%d close=%d", commits.Load(), f.captures.Load(), f.closes.Load())
	}
}

func eventualSnapshotBytes(t *testing.T, f *eventualSnapshotRPCFixture) (meta.MutationSnapshotInfo, []byte) {
	t.Helper()
	snapshot, err := f.capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Reader.Close()
	data, err := io.ReadAll(snapshot.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot.Info, data
}

func eventualSnapshotBegin(t *testing.T, f *eventualSnapshotRPCFixture, info meta.MutationSnapshotInfo) eventualSnapshotReady {
	t.Helper()
	reply, err := eventualSnapshotDirect(t, f, "eventual.snapshot.begin", eventualSnapshotRequest{EventualHome: eventualHome(f.config), Info: info})
	if err != nil {
		t.Fatal(err)
	}
	ready, ok := reply.(eventualSnapshotReady)
	if !ok {
		t.Fatalf("begin result=%T", reply)
	}
	return ready
}

func eventualSnapshotUploadBytes(t *testing.T, f *eventualSnapshotRPCFixture, token string, data []byte) {
	t.Helper()
	for offset := 0; offset < len(data); {
		end := min(len(data), offset+EventualSnapshotChunkBytes)
		reply, err := eventualSnapshotDirect(t, f, "eventual.snapshot.chunk", eventualSnapshotPart{EventualHome: eventualHome(f.config), Token: token, Offset: uint64(offset), Data: data[offset:end]})
		if err != nil {
			t.Fatal(err)
		}
		part, ok := reply.(eventualSnapshotOffset)
		if !ok || part.Offset != uint64(end) || part.Token != token {
			t.Fatalf("chunk reply=%+v", reply)
		}
		offset = end
	}
}

func TestEventualSnapshotRPCUploadValidationAndExactReceiptPreserveTail(t *testing.T) {
	f := newEventualSnapshotRPCFixture(t, nil)
	ctx := context.Background()
	f.append(t, "one", "prior-target-value")
	events, err := f.outbox.Read(ctx, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eventualSnapshotDirect(t, f, "eventual.apply", events[0]); err != nil {
		t.Fatal(err)
	}
	f.append(t, "two", "snapshot-new-value")
	info, data := eventualSnapshotBytes(t, f)
	home := eventualHome(f.config)
	request := eventualSnapshotRequest{EventualHome: home, Info: info}
	for _, field := range []string{"domain", "incarnation", "epoch", "info-domain", "info-incarnation", "info-epoch"} {
		t.Run(field, func(t *testing.T) {
			bad := request
			switch field {
			case "domain":
				bad.Domain = "other"
			case "incarnation":
				bad.HomeIncarnation = "other"
			case "epoch":
				bad.HomeEpoch = "other"
			case "info-domain":
				bad.Info.Domain = "other"
			case "info-incarnation":
				bad.Info.HomeIncarnation = "other"
			case "info-epoch":
				bad.Info.HomeEpoch = "other"
			}
			for _, method := range []string{"eventual.snapshot.begin", "eventual.snapshot.receipt"} {
				_, err := eventualSnapshotDirect(t, f, method, bad)
				eventualSnapshotRequireCode(t, err, string(cluster.CodePermissionDenied))
			}
		})
	}
	ready := eventualSnapshotBegin(t, f, info)
	if ready.Installed || len(ready.Token) != 32 || ready.Sequence != 1 {
		t.Fatalf("new upload=%+v", ready)
	}
	events, err = f.outbox.Read(ctx, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = eventualSnapshotDirect(t, f, "eventual.apply", events[0])
	eventualSnapshotRequireCode(t, err, string(cluster.CodeUnavailable))
	base := eventualSnapshotPart{EventualHome: home, Token: ready.Token}
	cases := []struct {
		name, method, code string
		change             func(*eventualSnapshotPart)
	}{
		{"wrong-token", "eventual.snapshot.chunk", string(cluster.CodeNotFound), func(p *eventualSnapshotPart) { p.Token = "missing"; p.Data = []byte{1} }},
		{"wrong-offset", "eventual.snapshot.chunk", string(cluster.CodeConflict), func(p *eventualSnapshotPart) { p.Offset = 1; p.Data = []byte{1} }},
		{"foreign-home", "eventual.snapshot.chunk", string(cluster.CodePermissionDenied), func(p *eventualSnapshotPart) { p.HomeEpoch = "foreign"; p.Data = []byte{1} }},
		{"empty-chunk", "eventual.snapshot.chunk", string(cluster.CodeInvalidArgument), func(p *eventualSnapshotPart) {}},
		{"oversized-chunk", "eventual.snapshot.chunk", string(cluster.CodeInvalidArgument), func(p *eventualSnapshotPart) { p.Data = make([]byte, EventualSnapshotChunkBytes+1) }},
		{"past-declared-size", "eventual.snapshot.chunk", string(cluster.CodeInvalidArgument), func(p *eventualSnapshotPart) { p.Data = make([]byte, len(data)+1) }},
		{"premature-commit", "eventual.snapshot.commit", string(cluster.CodeInvalidArgument), func(p *eventualSnapshotPart) {}},
		{"commit-with-data", "eventual.snapshot.commit", string(cluster.CodeInvalidArgument), func(p *eventualSnapshotPart) { p.Data = []byte{1} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			part := base
			tc.change(&part)
			_, err := eventualSnapshotDirect(t, f, tc.method, part)
			eventualSnapshotRequireCode(t, err, tc.code)
		})
	}
	// A lost begin/chunk reply is recovered with a fresh upload. Its old token
	// cannot append or commit into the replacement spool.
	replacement := eventualSnapshotBegin(t, f, info)
	if replacement.Token == ready.Token || replacement.Installed {
		t.Fatalf("replacement upload=%+v; old=%+v", replacement, ready)
	}
	_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.chunk", eventualSnapshotPart{EventualHome: home, Token: ready.Token, Data: data[:1]})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeNotFound))
	corrupt := bytes.Clone(data)
	corrupt[len(corrupt)-1] ^= 1
	eventualSnapshotUploadBytes(t, f, replacement.Token, corrupt)
	_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.commit", eventualSnapshotPart{EventualHome: home, Token: replacement.Token, Offset: uint64(len(corrupt))})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeUnavailable))
	eventualAssertValue(t, f.store, "one", "prior-target-value")
	if position, err := meta.ReadMutationPosition(ctx, f.store, f.config.Domain); err != nil || position.Sequence != 1 {
		t.Fatalf("invalid stream changed position=%+v error=%v", position, err)
	}
	if _, found, err := meta.ReadMutationSnapshotReceipt(ctx, f.store, f.config.Domain); err != nil || found {
		t.Fatalf("invalid stream published receipt found=%t error=%v", found, err)
	}
	valid := eventualSnapshotBegin(t, f, info)
	eventualSnapshotUploadBytes(t, f, valid.Token, data)
	reply, err := eventualSnapshotDirect(t, f, "eventual.snapshot.commit", eventualSnapshotPart{EventualHome: home, Token: valid.Token, Offset: info.Bytes})
	if err != nil {
		t.Fatal(err)
	}
	ack, ok := reply.(EventualSnapshotAck)
	if !ok || ack.Info != info || ack.Sequence != 2 {
		t.Fatalf("commit reply=%+v", reply)
	}
	f.append(t, "three", "preserved-tail")
	events, err = f.outbox.Read(ctx, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eventualSnapshotDirect(t, f, "eventual.apply", events[0]); err != nil {
		t.Fatal(err)
	}
	installed := eventualSnapshotBegin(t, f, info)
	if !installed.Installed || installed.Token != "" || installed.Sequence != 3 || installed.Info != info {
		t.Fatalf("exact receipt retry=%+v", installed)
	}
	eventualAssertValue(t, f.store, "three", "preserved-tail")
	reply, err = eventualSnapshotDirect(t, f, "eventual.snapshot.receipt", request)
	if err != nil {
		t.Fatal(err)
	}
	if ack := reply.(EventualSnapshotAck); ack.Sequence != 3 || ack.Info != info {
		t.Fatalf("exact receipt probe=%+v", ack)
	}
	wrong := info
	wrong.XXH3 = "00000000000000000000000000000000"
	_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.receipt", eventualSnapshotRequest{EventualHome: home, Info: wrong})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeNotFound))
	// An abandoned newer upload must not keep Apply blocked after discovering
	// an exact installed image. Receipt confirmation allocates no new spool and
	// therefore remains valid after the configured upload limit is lowered.
	newer, _ := eventualSnapshotBytes(t, f)
	abandoned := eventualSnapshotBegin(t, f, newer)
	if abandoned.Installed || abandoned.Token == "" {
		t.Fatalf("newer abandoned upload=%+v", abandoned)
	}
	abandonedPath := f.receiver.upload.file.Name()
	f.receiver.config.Snapshot.MaxBytes = 1
	reply, err = eventualSnapshotDirect(t, f, "eventual.snapshot.receipt", request)
	if err != nil || reply.(EventualSnapshotAck).Info != info {
		t.Fatalf("installed receipt rejected under lower spool limit: reply=%+v error=%v", reply, err)
	}
	installed = eventualSnapshotBegin(t, f, info)
	if !installed.Installed || installed.Sequence != 3 || installed.Token != "" {
		t.Fatalf("installed begin under lower spool limit=%+v", installed)
	}
	if _, err := os.Stat(abandonedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("installed begin retained abandoned spool: %v", err)
	}
	_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.chunk", eventualSnapshotPart{EventualHome: home, Token: abandoned.Token, Data: []byte{1}})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeNotFound))
	_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.receipt", eventualSnapshotRequest{EventualHome: home, Info: wrong})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeNotFound))
	f.append(t, "four", "apply-after-abandoned-upload")
	events, err = f.outbox.Read(ctx, 3, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eventualSnapshotDirect(t, f, "eventual.apply", events[0]); err != nil {
		t.Fatalf("exact installed begin left Apply blocked: %v", err)
	}
	eventualAssertValue(t, f.store, "four", "apply-after-abandoned-upload")
}

func TestEventualSnapshotRPCRejectsForeignServiceCredentials(t *testing.T) {
	f := newEventualSnapshotRPCFixture(t, nil)
	f.append(t, "one", "baseline")
	info, _ := eventualSnapshotBytes(t, f)
	for _, key := range []string{"foreign", "client", "scoped"} {
		t.Run(key, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := cluster.DialRPC(ctx, f.server.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "eventual-snapshot-test", NodeID: "meta-b", AccessKeyID: key, SecretAccessKey: eventualTestSecret, MaxMessageBytes: EventualRPCMessageBytes})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			for _, method := range []string{"eventual.snapshot.begin", "eventual.snapshot.receipt", "eventual.snapshot.chunk", "eventual.snapshot.commit"} {
				var reply any
				err := client.Call(ctx, method, eventualSnapshotRequest{EventualHome: eventualHome(f.config), Info: info}, &reply)
				eventualSnapshotRequireCode(t, err, string(cluster.CodePermissionDenied))
			}
		})
	}
}

func TestEventualSnapshotRPCRejectsInexactCommitAckThenUsesDurableReceipt(t *testing.T) {
	for _, field := range []string{"future-sequence", "domain", "epoch", "replica", "digest", "bytes"} {
		t.Run(field, func(t *testing.T) {
			f := newEventualSnapshotRPCFixture(t, func(next cluster.RPCHandler) cluster.RPCHandler {
				return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
					reply, err := next(ctx, p, method, raw)
					if method != "eventual.snapshot.commit" || err != nil {
						return reply, err
					}
					ack := reply.(EventualSnapshotAck)
					switch field {
					case "future-sequence":
						ack.Sequence++
					case "domain":
						ack.Domain = "foreign"
					case "epoch":
						ack.HomeEpoch = "foreign"
					case "replica":
						ack.ReplicaID = "foreign"
					case "digest":
						ack.Info.XXH3 = "00000000000000000000000000000000"
					case "bytes":
						ack.Info.Bytes++
					}
					return ack, nil
				}
			})
			f.append(t, "one", "baseline")
			f.prune(t)
			sender := f.sender(t, nil)
			if progress, err := sender.ReplicateOnce(context.Background()); !errors.Is(err, ErrEventualAck) || progress {
				t.Fatalf("bad ACK accepted: progress=%t error=%v", progress, err)
			}
			eventualSnapshotAssertCursor(t, f, 0)
			if err := sender.CatchUp(context.Background()); err != nil {
				t.Fatal(err)
			}
			eventualSnapshotAssertCursor(t, f, 1)
			if f.captures.Load() != 1 || f.closes.Load() != 1 {
				t.Fatalf("bad ACK retry recaptured baseline: capture=%d close=%d", f.captures.Load(), f.closes.Load())
			}
		})
	}
}

func TestEventualSnapshotRPCClosesOwnedReaderOnEverySenderFailure(t *testing.T) {
	for _, failure := range []string{"capture-error", "wrong-home", "issue-sync", "short-stream", "trailing-stream"} {
		t.Run(failure, func(t *testing.T) {
			f := newEventualSnapshotRPCFixture(t, nil)
			f.append(t, "one", "baseline")
			f.prune(t)
			captureError := errors.New("injected capture output failure")
			sender := f.sender(t, func(ctx context.Context) (*EventualSnapshot, error) {
				capture, err := f.capture(ctx)
				if err != nil {
					return capture, err
				}
				switch failure {
				case "capture-error":
					return capture, captureError // Ownership transfers even with an error.
				case "wrong-home":
					capture.Info.HomeEpoch = "foreign"
				case "issue-sync":
					f.sourceSync.failSync.Store(true)
				case "short-stream":
					capture.Reader.(*eventualSnapshotCountReader).Reader = io.LimitReader(capture.Reader.(*eventualSnapshotCountReader).Reader, int64(capture.Info.Bytes)-1)
				case "trailing-stream":
					capture.Reader.(*eventualSnapshotCountReader).Reader = io.MultiReader(capture.Reader.(*eventualSnapshotCountReader).Reader, bytes.NewReader([]byte{1}))
				}
				return capture, nil
			})
			if progress, err := sender.ReplicateOnce(context.Background()); err == nil || progress {
				t.Fatalf("%s: progress=%t error=%v", failure, progress, err)
			} else if failure == "capture-error" && !errors.Is(err, captureError) {
				t.Fatalf("capture error replaced: %v", err)
			}
			f.sourceSync.failSync.Store(false)
			if f.captures.Load() != 1 || f.closes.Load() != 1 {
				t.Fatalf("owned reader leaked/closed twice: capture=%d close=%d", f.captures.Load(), f.closes.Load())
			}
			eventualSnapshotAssertCursor(t, f, 0)
			if _, found, err := meta.ReadMutationSnapshotReceipt(context.Background(), f.store, f.config.Domain); err != nil || found {
				t.Fatalf("invalid transfer published receipt found=%t error=%v", found, err)
			}
		})
	}
}

type eventualSnapshotBlockingReader struct {
	entered      chan struct{}
	closeStarted chan struct{}
	allowClose   chan struct{}
	closed       chan struct{}
	readOnce     sync.Once
	closeOnce    sync.Once
	closes       atomic.Int64
}

func (r *eventualSnapshotBlockingReader) Read([]byte) (int, error) {
	r.readOnce.Do(func() { close(r.entered) })
	<-r.closed
	return 0, io.ErrClosedPipe
}

func (r *eventualSnapshotBlockingReader) Close() error {
	r.closes.Add(1)
	r.closeOnce.Do(func() {
		close(r.closeStarted)
		<-r.allowClose
		close(r.closed)
	})
	return nil
}

func TestEventualSnapshotRPCSenderCloseCancelsBlockedReaderAndJoinsClose(t *testing.T) {
	f := newEventualSnapshotRPCFixture(t, nil)
	f.append(t, "one", "baseline")
	f.prune(t)
	info, _ := eventualSnapshotBytes(t, f)
	reader := &eventualSnapshotBlockingReader{entered: make(chan struct{}), closeStarted: make(chan struct{}), allowClose: make(chan struct{}), closed: make(chan struct{})}
	var allowOnce sync.Once
	allowClose := func() { allowOnce.Do(func() { close(reader.allowClose) }) }
	sender := f.sender(t, func(context.Context) (*EventualSnapshot, error) {
		return &EventualSnapshot{Info: info, Reader: reader}, nil
	})
	t.Cleanup(allowClose)
	delivery := make(chan error, 1)
	go func() { _, err := sender.ReplicateOnce(context.Background()); delivery <- err }()
	select {
	case <-reader.entered:
	case err := <-delivery:
		t.Fatalf("delivery stopped before blocked read: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("sender never read snapshot")
	}
	closed := make(chan error, 1)
	go func() { closed <- sender.Close() }()
	select {
	case <-reader.closeStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sender cancellation did not close owned reader")
	}
	select {
	case err := <-closed:
		t.Fatalf("sender Close returned before reader Close joined: %v", err)
	default:
	}
	allowClose()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sender Close failed to join delivery")
	}
	select {
	case err := <-delivery:
		if err == nil {
			t.Fatal("cancelled delivery succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("delivery still running after sender Close")
	}
	if reader.closes.Load() != 1 {
		t.Fatalf("owned reader Close calls=%d", reader.closes.Load())
	}
	eventualSnapshotAssertCursor(t, f, 0)
	// Sender borrows Home/outbox; their owner can continue after the join.
	f.append(t, "two", "source-still-usable")
}

func TestEventualSnapshotRPCReceiverCloseRemovesOnlyOwnedSpool(t *testing.T) {
	f := newEventualSnapshotRPCFixture(t, nil)
	f.append(t, "one", "baseline")
	info, data := eventualSnapshotBytes(t, f)
	ready := eventualSnapshotBegin(t, f, info)
	_, err := eventualSnapshotDirect(t, f, "eventual.snapshot.chunk", eventualSnapshotPart{EventualHome: eventualHome(f.config), Token: ready.Token, Data: data[:1]})
	if err != nil {
		t.Fatal(err)
	}
	spool := f.receiver.snapshotDirectory
	unrelated := filepath.Join(filepath.Dir(spool), "unrelated-upload-owner")
	if err := os.WriteFile(unrelated, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(spool); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("receiver spool remains: %v", err)
	}
	if data, err := os.ReadFile(unrelated); err != nil || string(data) != "preserve" {
		t.Fatalf("unrelated spool changed: %q %v", data, err)
	}
	_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.begin", eventualSnapshotRequest{EventualHome: eventualHome(f.config), Info: info})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeUnavailable))
	if err := f.store.View(context.Background(), func(meta.ReadTx) error { return nil }); err != nil {
		t.Fatalf("receiver closed its borrowed store: %v", err)
	}
}

func TestEventualSnapshotRPCRejectsFutureReceiptProbe(t *testing.T) {
	var info meta.MutationSnapshotInfo
	f := newEventualSnapshotRPCFixture(t, func(next cluster.RPCHandler) cluster.RPCHandler {
		return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method == "eventual.snapshot.receipt" {
				return EventualSnapshotAck{EventualStatus: EventualStatus{EventualHome: EventualHome{Domain: info.Domain, HomeIncarnation: info.HomeIncarnation, HomeEpoch: info.HomeEpoch}, Version: EventualRPCVersion, ReplicaID: "replica-b", Sequence: info.Sequence + 1}, Info: info}, nil
			}
			return next(ctx, p, method, raw)
		}
	})
	f.append(t, "one", "baseline")
	info, _ = eventualSnapshotBytes(t, f)
	if err := f.outbox.IssueSnapshot(context.Background(), "replica-b", info); err != nil {
		t.Fatal(err)
	}
	sender := f.sender(t, func(context.Context) (*EventualSnapshot, error) {
		return nil, fmt.Errorf("unexpected capture after malformed probe ACK")
	})
	if progress, err := sender.ReplicateOnce(context.Background()); !errors.Is(err, ErrEventualAck) || progress {
		t.Fatalf("future receipt ACK accepted: progress=%t error=%v", progress, err)
	}
	eventualSnapshotAssertCursor(t, f, 0)
}

func TestEventualSnapshotRPCRepairsSameHeadDiskRegression(t *testing.T) {
	for _, mode := range []string{"empty", "partial"} {
		t.Run(mode, func(t *testing.T) {
			var active atomic.Pointer[EventualReceiver]
			f := newEventualSnapshotRPCFixture(t, func(next cluster.RPCHandler) cluster.RPCHandler {
				return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
					if current := active.Load(); current != nil {
						return current.HandleRPC(ctx, p, method, raw)
					}
					return next(ctx, p, method, raw)
				}
			})
			ctx := context.Background()
			f.append(t, "one", "baseline-one")
			f.append(t, "two", "baseline-two")
			events, err := f.outbox.Read(ctx, 0, 1)
			if err != nil {
				t.Fatal(err)
			}
			f.prune(t)
			sender := f.sender(t, nil)
			if err := sender.CatchUp(ctx); err != nil {
				t.Fatal(err)
			}
			original, found, err := meta.ReadMutationSnapshotReceipt(ctx, f.store, f.config.Domain)
			if err != nil || !found {
				t.Fatalf("original receipt found=%t error=%v", found, err)
			}
			eventualSnapshotAssertCursor(t, f, 2)
			// This is the test-owned target only. Stop its receiver and close all
			// handles before simulating disk loss, then route to a fresh owner.
			if err := f.receiver.Close(); err != nil {
				t.Fatal(err)
			}
			if err := f.store.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(f.options.Path); err != nil {
				t.Fatal(err)
			}
			f.store, err = OpenReplicaStore(ctx, ReplicaStoreConfig{Options: f.options, Home: f.config})
			if err != nil {
				t.Fatal(err)
			}
			if mode == "partial" {
				if err := meta.ApplyMutationEvent(ctx, f.store, events[0]); err != nil {
					t.Fatal(err)
				}
			}
			f.receiver, err = NewEventualReceiver(ctx, EventualReceiverConfig{Engine: f.store, ReplicaID: "replica-b", Home: f.config, SourcePrincipal: "home-a", Snapshot: &EventualSnapshotReceiverConfig{Store: f.store, Directory: filepath.Dir(f.options.Path)}})
			if err != nil {
				t.Fatal(err)
			}
			active.Store(f.receiver)
			if err := sender.CatchUp(ctx); err != nil {
				t.Fatal(err)
			}
			eventualSnapshotAssertCursor(t, f, 2)
			eventualAssertValue(t, f.store, "one", "baseline-one")
			eventualAssertValue(t, f.store, "two", "baseline-two")
			installed, found, err := meta.ReadMutationSnapshotReceipt(ctx, f.store, f.config.Domain)
			if err != nil || !found || installed != original {
				t.Fatalf("same-head rebuild receipt=%+v found=%t error=%v; want %+v", installed, found, err, original)
			}
			if f.captures.Load() != 2 || f.closes.Load() != 2 {
				t.Fatalf("same-head recapture/close=%d/%d", f.captures.Load(), f.closes.Load())
			}
		})
	}
}

func TestEventualSnapshotRPCDeclaredInfoMustMatchInstalledStream(t *testing.T) {
	f := newEventualSnapshotRPCFixture(t, nil)
	f.append(t, "one", "baseline")
	info, data := eventualSnapshotBytes(t, f)
	wrong := info
	wrong.XXH3 = "00000000000000000000000000000000"
	ready := eventualSnapshotBegin(t, f, wrong)
	eventualSnapshotUploadBytes(t, f, ready.Token, data)
	_, err := eventualSnapshotDirect(t, f, "eventual.snapshot.commit", eventualSnapshotPart{EventualHome: eventualHome(f.config), Token: ready.Token, Offset: wrong.Bytes})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeUnavailable))
	if sequence, err := meta.ReadMutationSequence(context.Background(), f.store, f.config.Domain); err != nil || sequence != 0 {
		t.Fatalf("mismatched declaration changed target sequence=%d error=%v", sequence, err)
	}
	if _, found, err := meta.ReadMutationSnapshotReceipt(context.Background(), f.store, f.config.Domain); err != nil || found {
		t.Fatalf("mismatched declaration published receipt found=%t error=%v", found, err)
	}
	f.receiver.config.Snapshot.MaxBytes = info.Bytes - 1
	_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.begin", eventualSnapshotRequest{EventualHome: eventualHome(f.config), Info: info})
	eventualSnapshotRequireCode(t, err, string(cluster.CodeResourceExhausted))
}

func TestEventualSnapshotRPCReconnectsAfterConnectedClientCloses(t *testing.T) {
	f := newEventualSnapshotRPCFixture(t, nil)
	f.append(t, "one", "snapshot-baseline")
	f.prune(t)
	sender := f.sender(t, nil)
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventualSnapshotAssertCursor(t, f, 1)
	connected := sender.rpc
	if connected == nil {
		t.Fatal("successful catch-up has no connected RPC client")
	}
	if err := connected.Close(); err != nil {
		t.Fatal(err)
	}
	f.append(t, "two", "tail-after-disconnect")
	if progress, err := sender.ReplicateOnce(context.Background()); err == nil || progress {
		t.Fatalf("closed client: progress=%t error=%v", progress, err)
	} else {
		var remote *cluster.RPCError
		if !errors.As(err, &remote) || remote.Code != cluster.CodeUnavailable {
			t.Fatalf("closed client did not return typed unavailable: %v", err)
		}
	}
	if sender.rpc != nil {
		t.Fatal("failed Call retained the closed RPC client")
	}
	eventualSnapshotAssertCursor(t, f, 1)
	if err := sender.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sender.rpc == nil || sender.rpc == connected {
		t.Fatal("catch-up did not establish a replacement RPC connection")
	}
	eventualSnapshotAssertCursor(t, f, 2)
	eventualAssertValue(t, f.store, "one", "snapshot-baseline")
	eventualAssertValue(t, f.store, "two", "tail-after-disconnect")
	if f.captures.Load() != 1 || f.closes.Load() != 1 {
		t.Fatalf("connection retry recaptured baseline: capture=%d close=%d", f.captures.Load(), f.closes.Load())
	}
}
