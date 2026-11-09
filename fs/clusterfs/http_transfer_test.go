package clusterfs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

type transferTestContextKey struct{}

// This is the public BeginPrincipal contract: a confirmed credential update
// owns the write side, and a request retains its read ownership until release.
type transferTestBarrier struct {
	operations sync.RWMutex
	disabled   atomic.Bool
	active     atomic.Int32
	attempted  chan struct{}
	entered    chan struct{}
}

func (b *transferTestBarrier) begin(ctx context.Context, p cluster.Principal) (func(), error) {
	httpTransfer, _ := ctx.Value(transferTestContextKey{}).(bool)
	if httpTransfer {
		b.attempted <- struct{}{}
	}
	for !b.operations.TryRLock() {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	if err := b.check(ctx, p); err != nil {
		b.operations.RUnlock()
		return nil, err
	}
	if httpTransfer {
		b.active.Add(1)
		b.entered <- struct{}{}
	}
	return func() {
		if httpTransfer {
			b.active.Add(-1)
		}
		b.operations.RUnlock()
	}, nil
}

func (b *transferTestBarrier) check(context.Context, cluster.Principal) error {
	if b.disabled.Load() {
		return errors.New("credential revoked")
	}
	return nil
}

func (b *transferTestBarrier) revoke() <-chan error {
	done := make(chan error, 1)
	go func() {
		b.operations.Lock()
		b.disabled.Store(true)
		b.operations.Unlock()
		done <- nil
	}()
	return done
}

type transferTestFixture struct {
	*integrationFixture
	client  *Client
	file    *File
	barrier *transferTestBarrier
	armed   atomic.Bool
}

func newHTTPTransferFixture(t *testing.T, maxIO int, wrap func(http.ResponseWriter, *http.Request) http.ResponseWriter) *transferTestFixture {
	t.Helper()
	f := &transferTestFixture{integrationFixture: newIntegrationFixture(t, t.TempDir(), false, 64<<10), barrier: &transferTestBarrier{attempted: make(chan struct{}, 8), entered: make(chan struct{}, 8)}}
	f.server.cfg.MaxIO = maxIO
	f.server.cfg.BeginPrincipal = f.barrier.begin
	f.server.cfg.AuthorizePrincipal = f.barrier.check
	f.http.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/files/") && f.armed.Load() {
			r = r.WithContext(context.WithValue(r.Context(), transferTestContextKey{}, true))
			if wrap != nil {
				w = wrap(w, r)
			}
		}
		f.server.ServeHTTP(w, r)
	})
	f.client = f.dial("writer", nil)
	// Revocation intentionally makes session.close fail authentication. Still
	// close its transport before the fixture stops and drains the server.
	f.clients = nil
	t.Cleanup(func() { _ = f.client.Close() })
	file, err := f.client.CreateData(context.Background(), 1, "bounded-transfer", 0)
	if err != nil {
		t.Fatal(err)
	}
	f.file = file.(*File)
	return f
}

func (f *transferTestFixture) plan(t *testing.T, operation string, payload []byte) *plan {
	t.Helper()
	r, err := f.file.call(context.Background(), operation+".plan", request{Size: int64(len(payload)), Hash: chunk.Hash(payload)})
	if err != nil || r.Plan == nil {
		t.Fatalf("%s plan=%+v err=%v", operation, r.Plan, err)
	}
	return r.Plan
}

func (f *transferTestFixture) request(t *testing.T, p *plan, body []byte) *http.Request {
	t.Helper()
	method := http.MethodGet
	var reader io.Reader
	if p.Operation == "file.write" {
		method, reader = http.MethodPut, bytes.NewReader(body)
	}
	r, err := http.NewRequest(method, f.http.URL+"/v1/files/"+p.ID, reader)
	if err != nil {
		t.Fatal(err)
	}
	if err = cluster.SignRequest(r, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: "bounded-http"}); err != nil {
		t.Fatal(err)
	}
	return r
}

func transferAwait[T any](t *testing.T, done <-chan T) T {
	t.Helper()
	select {
	case value := <-done:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("bounded file transfer did not finish")
		var zero T
		return zero
	}
}

func transferAssertWaiting(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("revocation ACK overtook admitted HTTP transfer: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
}

func (f *transferTestFixture) connection(t *testing.T) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(f.http.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func (f *transferTestFixture) assertUnchanged(t *testing.T, want []byte) {
	t.Helper()
	f.server.mu.Lock()
	shared := f.server.files[f.file.Inode()]
	f.server.mu.Unlock()
	shared.mu.Lock()
	defer shared.mu.Unlock()
	got := make([]byte, len(want))
	if _, err := shared.file.ReadAt(context.Background(), got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("incomplete/canceled transfer changed file: %q %v", got, err)
	}
}

func TestFileHTTPGuardSlowBodyUsesTicketExpiryServerTTLAndServiceCancellation(t *testing.T) {
	for _, bound := range []string{"ticket-expiry", "server-ttl", "server-cancel"} {
		t.Run(bound, func(t *testing.T) {
			f := newHTTPTransferFixture(t, 4<<20, nil)
			want := []byte("retain previously committed bytes")
			if _, err := f.file.WriteAt(context.Background(), want, 0); err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("incomplete overwrite"), 4096)
			p := f.plan(t, "write", payload)
			if bound == "ticket-expiry" {
				credentials, err := f.server.cfg.Authority.Issue("writer", cluster.Grant{TargetNodeID: p.NodeID, Operation: p.Operation, VolumeID: f.storage.VolumeID(), PlanID: p.ID, Objects: []cluster.ObjectScope{p.Object}, Expires: time.Now().Add(250 * time.Millisecond)})
				if err != nil {
					t.Fatal(err)
				}
				p.Credentials = credentials
			} else if bound == "server-ttl" {
				f.server.cfg.PlanTTL = 250 * time.Millisecond
			}
			f.armed.Store(true)
			request := f.request(t, p, payload)
			var wire bytes.Buffer
			if err := request.Write(&wire); err != nil {
				t.Fatal(err)
			}
			boundary := bytes.Index(wire.Bytes(), []byte("\r\n\r\n")) + 4
			conn := f.connection(t)
			if _, err := conn.Write(wire.Bytes()[:boundary+1]); err != nil {
				t.Fatal(err)
			}
			transferAwait(t, f.barrier.entered)
			ack := f.barrier.revoke()
			transferAssertWaiting(t, ack)
			if bound == "server-cancel" {
				f.server.cancel()
			}
			if err := transferAwait(t, ack); err != nil {
				t.Fatal(err)
			}
			if f.barrier.active.Load() != 0 {
				t.Fatal("body wait retained user admission")
			}
			f.assertUnchanged(t, want)
		})
	}
}

func TestFileHTTPGuardInterruptsBlockedTCPResponse(t *testing.T) {
	for _, cancelServer := range []bool{false, true} {
		t.Run(fmt.Sprint("cancel=", cancelServer), func(t *testing.T) {
			f := newHTTPTransferFixture(t, 16<<20, nil)
			payload := bytes.Repeat([]byte("large read snapshot"), 440000)
			if _, err := f.file.WriteAt(context.Background(), payload, 0); err != nil {
				t.Fatal(err)
			}
			p := f.plan(t, "read", payload)
			if !cancelServer {
				f.server.cfg.PlanTTL = 250 * time.Millisecond
			}
			f.armed.Store(true)
			conn := f.connection(t)
			if err := conn.(*net.TCPConn).SetReadBuffer(1024); err != nil {
				t.Fatal(err)
			}
			if err := f.request(t, p, nil).Write(conn); err != nil {
				t.Fatal(err)
			}
			transferAwait(t, f.barrier.entered)
			ack := f.barrier.revoke()
			transferAssertWaiting(t, ack)
			if cancelServer {
				f.server.cancel()
			}
			if err := transferAwait(t, ack); err != nil {
				t.Fatal(err)
			}
			if f.barrier.active.Load() != 0 {
				t.Fatal("blocked response retained user admission")
			}
		})
	}
}

type transferFlushWriter struct {
	http.ResponseWriter
	entered chan<- struct{}
	release <-chan struct{}
}

func (w *transferFlushWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *transferFlushWriter) FlushError() error {
	w.entered <- struct{}{}
	<-w.release
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func TestFileHTTPGuardKeepsSmallWriteAcknowledgementThroughFlush(t *testing.T) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	f := newHTTPTransferFixture(t, 4<<20, func(w http.ResponseWriter, _ *http.Request) http.ResponseWriter {
		return &transferFlushWriter{w, entered, release}
	})
	payload := []byte("durable file acknowledgement must flush before revocation ACK")
	p := f.plan(t, "write", payload)
	f.armed.Store(true)
	result := make(chan error, 1)
	go func() {
		body, err := f.client.transfer(context.Background(), *p, payload)
		if err == nil {
			var ack reply
			err = json.Unmarshal(body, &ack)
			if err == nil && (ack.N != len(payload) || ack.err() != nil) {
				err = errors.New("incorrect write acknowledgement")
			}
		}
		result <- err
	}()
	transferAwait(t, entered)
	ack := f.barrier.revoke()
	transferAssertWaiting(t, ack)
	once.Do(func() { close(release) })
	if err := transferAwait(t, result); err != nil {
		t.Fatal(err)
	}
	if err := transferAwait(t, ack); err != nil {
		t.Fatal(err)
	}
	f.assertUnchanged(t, payload)
}

func TestFileHTTPAllAdmissionAndLockWaitsRespectDeadline(t *testing.T) {
	for _, blocked := range []string{"account-admission", "namespace-admission", "server-lock", "plan-lock", "file-lock"} {
		t.Run(blocked, func(t *testing.T) {
			f := newHTTPTransferFixture(t, 4<<20, nil)
			want := []byte("keep old bytes while a request waits for ownership")
			if _, err := f.file.WriteAt(context.Background(), want, 0); err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("replacement"), 100)
			p := f.plan(t, "write", payload)
			f.server.cfg.PlanTTL = 150 * time.Millisecond
			f.server.mu.Lock()
			active := f.server.plans[p.ID]
			f.server.mu.Unlock()
			var unlock func()
			switch blocked {
			case "account-admission":
				f.barrier.operations.Lock()
				unlock = f.barrier.operations.Unlock
			case "namespace-admission":
				admission, _ := NewAdmission(1)
				if err := admission.Configure("", 1, 1); err != nil {
					t.Fatal(err)
				}
				f.server.cfg.Admission = admission
				var err error
				unlock, err = admission.Acquire(context.Background(), "")
				if err != nil {
					t.Fatal(err)
				}
			case "server-lock":
				f.server.mu.Lock()
				unlock = f.server.mu.Unlock
			case "plan-lock":
				active.mu.Lock()
				unlock = active.mu.Unlock
			case "file-lock":
				active.file.mu.Lock()
				unlock = active.file.mu.Unlock
			}
			var once sync.Once
			defer once.Do(unlock)
			f.armed.Store(true)
			done := make(chan error, 1)
			go func() {
				_, err := f.client.transfer(context.Background(), *p, payload)
				done <- err
			}()
			transferAwait(t, f.barrier.attempted)
			var ack <-chan error
			if blocked != "account-admission" {
				transferAwait(t, f.barrier.entered)
				ack = f.barrier.revoke()
				transferAssertWaiting(t, ack)
			}
			if err := transferAwait(t, done); err == nil {
				t.Fatal("expired ownership wait returned success")
			}
			if ack != nil {
				if err := transferAwait(t, ack); err != nil {
					t.Fatal(err)
				}
			}
			once.Do(unlock)
			if f.barrier.active.Load() != 0 {
				t.Fatal("expired lock/admission wait retained user guard")
			}
			f.assertUnchanged(t, want)
		})
	}
}
