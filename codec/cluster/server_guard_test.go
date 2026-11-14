package cluster_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	compute "github.com/lfhy/compactfs/codec/cluster"
	control "github.com/lfhy/compactfs/fs/cluster"
)

type guardedComputeFixture struct {
	gate   *control.PersistentGate
	rev    *control.RevocationGate
	keys   control.NodeKeys
	issuer *authHarness
	server *compute.Server
	http   *httptest.Server
}

func newGuardedCompute(t *testing.T, primary codec.Codec, adjust func(*compute.ServerConfig), wrap func(http.Handler) http.Handler) *guardedComputeFixture {
	t.Helper()
	keys := control.NodeKeys{TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}
	dir := t.TempDir()
	gate, err := control.OpenPersistentGate(filepath.Join(dir, "gate.json"), control.Config{Role: "compress", ClusterID: "compute-tests", NodeID: "compute-a", Incarnation: "cluster-inc", AuthEpoch: 1, OwnKeys: &keys})
	if err != nil {
		t.Fatal(err)
	}
	rev, err := control.OpenRevocationGate(filepath.Join(dir, "revocations.db"), gate)
	if err != nil {
		t.Fatal(err)
	}
	f := &guardedComputeFixture{gate: gate, rev: rev, keys: keys, issuer: &authHarness{gate.Authority()}}
	cfg := compute.ServerConfig{NodeID: "compute-a", StorageIncarnation: "compute-inc", Codecs: map[string]codec.Codec{"gzip": primary}, MaxConcurrent: 1, QueueDepth: 1, Timeout: 3 * time.Second,
		Guard: func(ctx context.Context, fn func() error) error {
			return gate.Guard(ctx, func() error { return rev.Guard(ctx, fn) })
		}, Authorize: func(r *http.Request, job compute.Job) error {
			a := &authHarness{gate.Authority()}
			if err := a.verifyRequest(r, job); err != nil {
				return err
			}
			claims, _, err := a.authority.VerifyCredentials(r.Header.Get(control.HeaderAccessKey), r.Header.Get(control.HeaderSecurityToken), job.NodeID)
			if err != nil {
				return err
			}
			return rev.Check(claims.Grant)
		}, SignResponse: func(r *http.Request, result compute.Result, h http.Header) error {
			return (&authHarness{gate.Authority()}).sign(r, result, h)
		}}
	if adjust != nil {
		adjust(&cfg)
	}
	f.server, err = compute.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	var handler http.Handler = f.server
	if wrap != nil {
		handler = wrap(handler)
	}
	mux.Handle(compute.EncodePath, handler)
	mux.Handle("/v1/authority/revocations", rev)
	f.http = httptest.NewServer(mux)
	t.Cleanup(f.http.Close)
	return f
}

func (f *guardedComputeFixture) request(t *testing.T, ctx context.Context, id string, raw []byte) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, f.http.URL+compute.EncodePath, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", "application/octet-stream")
	j := compute.Job{Version: compute.Version, Operation: compute.EncodeOperation, NodeID: "compute-a", StorageIncarnation: "compute-inc", RequestID: id, Algorithm: "gzip", RawHash: compute.Hash(raw), RawSize: int64(len(raw))}
	if err := compute.SetJob(r, j); err != nil {
		t.Fatal(err)
	}
	grant := control.Grant{TargetNodeID: j.NodeID, StorageIncarnation: j.StorageIncarnation, Operation: j.Operation, PlanID: j.RequestID, Objects: []control.ObjectScope{{ID: j.RequestID, Size: j.RawSize, Hash: j.RawHash}}, Expires: time.Now().Add(time.Minute), OriginAccessKeyID: "user-ak", CredentialRevision: 1}
	credentials, err := f.issuer.authority.Issue("alice", grant)
	if err != nil {
		t.Fatal(err)
	}
	if err = control.SignRequest(r, credentials, control.RequestScope{TargetNodeID: j.NodeID, Operation: j.Operation, RequestID: j.RequestID, Object: grant.Objects[0]}); err != nil {
		t.Fatal(err)
	}
	r.Header.Set("X-Test-Compute-Job-Proof", control.SignResponseProof(credentials.SecretAccessKey, []byte(r.Header.Get(compute.JobHeader))))
	return r.WithContext(context.WithValue(ctx, secretKey{}, credentials.SecretAccessKey))
}

type guardedComputeReply struct {
	status int
	err    error
}

func (f *guardedComputeFixture) execute(r *http.Request, raw []byte) <-chan guardedComputeReply {
	done := make(chan guardedComputeReply, 1)
	go func() {
		response, err := f.http.Client().Do(r)
		if err != nil {
			done <- guardedComputeReply{err: err}
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err == nil && response.StatusCode == http.StatusOK {
			var result compute.Result
			result, err = compute.ResponseResult(response)
			if err == nil {
				err = f.issuer.verifyResponse(response, result)
			}
			if err == nil {
				var decoded bytes.Buffer
				err = f.serverDecode(result.Codec, body, &decoded)
				if err == nil && !bytes.Equal(decoded.Bytes(), raw) {
					err = errors.New("guarded response changed bytes")
				}
			}
		}
		done <- guardedComputeReply{response.StatusCode, err}
	}()
	return done
}

func (*guardedComputeFixture) serverDecode(name string, body []byte, output io.Writer) error {
	if name == "raw" {
		_, err := output.Write(body)
		return err
	}
	c, err := codec.NewGzip(1)
	if err != nil {
		return err
	}
	return c.Decode(context.Background(), bytes.NewReader(body), output)
}

func (f *guardedComputeFixture) revoke(ctx context.Context) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- control.InstallRevocations(ctx, f.http.Client(), f.http.URL, f.keys, f.gate.State(), []control.CredentialRevocation{{Sequence: 1, AK: "user-ak", Revision: 2, Disabled: true}})
	}()
	return done
}

func computeAwait[T any](t *testing.T, done <-chan T) T {
	t.Helper()
	select {
	case value := <-done:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("guarded compute operation did not finish")
		var zero T
		return zero
	}
}

func computeAssertWaiting(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("revocation/epoch ACK overtook admitted compute publication: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
}

type sequencedGuardCodec struct {
	codec.Codec
	entered chan int
	release []chan struct{}
	calls   atomic.Int32
}

func (c *sequencedGuardCodec) Encode(ctx context.Context, raw []byte, output io.Writer) (codec.Stats, error) {
	call := int(c.calls.Add(1)) - 1
	c.entered <- call
	if call < len(c.release) {
		select {
		case <-ctx.Done():
			return codec.Stats{}, ctx.Err()
		case <-c.release[call]:
		}
	}
	return c.Codec.Encode(ctx, raw, output)
}

func TestComputeRevocationACKWaitsForQueuedAndSlowCodecPublication(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	primary := &sequencedGuardCodec{Codec: gzip(t), entered: make(chan int, 4), release: []chan struct{}{make(chan struct{}), make(chan struct{})}}
	f := newGuardedCompute(t, primary, nil, nil)
	raw := bytes.Repeat([]byte("guard queued and active jobs"), 1024)
	first := f.execute(f.request(t, ctx, "active", raw), raw)
	if computeAwait(t, primary.entered) != 0 {
		t.Fatal("wrong first codec call")
	}
	second := f.execute(f.request(t, ctx, "queued", raw), raw)
	deadline := time.Now().Add(time.Second)
	for f.server.Stats().QueueDepth != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if f.server.Stats().QueueDepth != 1 {
		t.Fatal("second request did not queue")
	}
	ack := f.revoke(ctx)
	computeAssertWaiting(t, ack)
	close(primary.release[0])
	if reply := computeAwait(t, first); reply.err != nil || reply.status != http.StatusOK {
		t.Fatalf("first result %+v", reply)
	}
	if computeAwait(t, primary.entered) != 1 {
		t.Fatal("queued job did not enter codec")
	}
	computeAssertWaiting(t, ack)
	close(primary.release[1])
	if reply := computeAwait(t, second); reply.err != nil || reply.status != http.StatusOK {
		t.Fatalf("queued result %+v", reply)
	}
	if err := computeAwait(t, ack); err != nil {
		t.Fatal(err)
	}
	if reply := computeAwait(t, f.execute(f.request(t, ctx, "revoked", raw), raw)); reply.err != nil || reply.status != http.StatusForbidden {
		t.Fatalf("revoked credentials received compute: %+v", reply)
	}
	if stats := f.server.Stats(); stats.Active != 0 || stats.QueueDepth != 0 || stats.Completed != 2 || primary.calls.Load() != 2 {
		t.Fatalf("resource or result leak: %+v", stats)
	}
}

type guardedFlushWriter struct {
	http.ResponseWriter
	ctx     context.Context
	entered chan struct{}
	release <-chan struct{}
}

func (w *guardedFlushWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *guardedFlushWriter) FlushError() error {
	close(w.entered)
	select {
	case <-w.ctx.Done():
		return w.ctx.Err()
	case <-w.release:
		return http.NewResponseController(w.ResponseWriter).Flush()
	}
}

func TestComputeRevocationACKWaitsForSigningAndHTTPFlush(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signing, signRelease := make(chan struct{}), make(chan struct{})
	flushing, flushRelease := make(chan struct{}), make(chan struct{})
	f := newGuardedCompute(t, gzip(t), func(cfg *compute.ServerConfig) {
		sign := cfg.SignResponse
		cfg.SignResponse = func(r *http.Request, result compute.Result, h http.Header) error {
			close(signing)
			select {
			case <-r.Context().Done():
				return r.Context().Err()
			case <-signRelease:
				return sign(r, result, h)
			}
		}
	}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(&guardedFlushWriter{w, r.Context(), flushing, flushRelease}, r)
		})
	})
	raw := bytes.Repeat([]byte("small compressed response needs flush"), 256)
	response := f.execute(f.request(t, ctx, "sign-and-flush", raw), raw)
	computeAwait(t, signing)
	ack := f.revoke(ctx)
	computeAssertWaiting(t, ack)
	close(signRelease)
	computeAwait(t, flushing)
	computeAssertWaiting(t, ack)
	close(flushRelease)
	if reply := computeAwait(t, response); reply.err != nil || reply.status != http.StatusOK {
		t.Fatalf("response %+v", reply)
	}
	if err := computeAwait(t, ack); err != nil {
		t.Fatal(err)
	}
}

func TestComputeGuardServerCancellationReleasesQueuedAndActiveWork(t *testing.T) {
	for _, epoch := range []bool{false, true} {
		t.Run(fmt.Sprint("epoch=", epoch), func(t *testing.T) {
			activeCtx, cancelActive := context.WithCancel(context.Background())
			defer cancelActive()
			queuedCtx, cancelQueued := context.WithCancel(context.Background())
			defer cancelQueued()
			activeExited, queuedExited := make(chan error, 1), make(chan error, 1)
			activeServerCancel, queuedServerCancel := make(chan context.CancelFunc, 1), make(chan context.CancelFunc, 1)
			primary := &sequencedGuardCodec{Codec: gzip(t), entered: make(chan int, 4), release: []chan struct{}{make(chan struct{})}}
			f := newGuardedCompute(t, primary, nil, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					job, err := compute.RequestJob(r)
					if err != nil {
						t.Errorf("parse observed compute request: %v", err)
						return
					}
					var serverCancel chan context.CancelFunc
					var exited chan error
					switch job.RequestID {
					case "cancel-active":
						serverCancel, exited = activeServerCancel, activeExited
					case "cancel-queued":
						serverCancel, exited = queuedServerCancel, queuedExited
					}
					if serverCancel != nil {
						ctx, cancel := context.WithCancel(r.Context())
						defer cancel()
						r = r.WithContext(ctx)
						serverCancel <- cancel
						defer func() { exited <- ctx.Err() }()
					}
					next.ServeHTTP(w, r)
				})
			})
			raw := bytes.Repeat([]byte("cancel releases revocation guard"), 512)
			first := f.execute(f.request(t, activeCtx, "cancel-active", raw), raw)
			if call := computeAwait(t, primary.entered); call != 0 {
				t.Fatalf("wrong active codec call: %d", call)
			}
			cancelActiveServer := computeAwait(t, activeServerCancel)
			defer cancelActiveServer()
			second := f.execute(f.request(t, queuedCtx, "cancel-queued", raw), raw)
			cancelQueuedServer := computeAwait(t, queuedServerCancel)
			defer cancelQueuedServer()
			queuePoll, queueDeadline := time.NewTicker(time.Millisecond), time.NewTimer(time.Second)
			defer queuePoll.Stop()
			defer queueDeadline.Stop()
			for f.server.Stats().QueueDepth != 1 {
				select {
				case <-queuePoll.C:
				case <-queueDeadline.C:
					t.Fatal("second request did not queue")
				}
			}
			var ack <-chan error
			if epoch {
				done := make(chan error, 1)
				next := f.gate.State()
				next.Epoch++
				go func() { done <- f.gate.Update(next) }()
				ack = done
			} else {
				ack = f.revoke(context.Background())
			}
			ackDone := false
			// Run before the fixture's HTTP and TempDir cleanups. A failure in
			// the assertions must not leave a gate publisher writing gate.json
			// while its owned directory is being removed.
			t.Cleanup(func() {
				if ackDone {
					return
				}
				cancelQueued()
				cancelActive()
				cancelQueuedServer()
				cancelActiveServer()
				select {
				case err := <-ack:
					if err != nil {
						t.Errorf("cleanup revocation/epoch ACK: %v", err)
					}
				case <-time.After(3 * time.Second):
					t.Error("cleanup revocation/epoch ACK did not finish")
				}
			})
			computeAssertWaiting(t, ack)
			// Exercise resource release after the server context is canceled.
			// An unread HTTP/1 body can delay disconnect detection, so client
			// cancellation alone is not a server cancellation ACK. Explicitly
			// wait for the client's cancellation result before explicitly canceling
			// the wrapper's context, so a server error response cannot win that
			// client-side race. Keep the active codec gated until the queued
			// handler returns; this does not time network propagation.
			cancelQueued()
			if reply := computeAwait(t, second); !errors.Is(reply.err, context.Canceled) {
				t.Fatalf("queued client result: %+v", reply)
			}
			cancelQueuedServer()
			if err := computeAwait(t, queuedExited); !errors.Is(err, context.Canceled) {
				t.Fatalf("queued server handler did not observe cancellation: %v", err)
			}
			if stats := f.server.Stats(); stats.Active != 1 || stats.QueueDepth != 0 || stats.Completed != 0 || primary.calls.Load() != 1 {
				t.Fatalf("queued cancellation released or entered active work: %+v codec calls=%d", stats, primary.calls.Load())
			}
			computeAssertWaiting(t, ack)
			cancelActive()
			if reply := computeAwait(t, first); !errors.Is(reply.err, context.Canceled) {
				t.Fatalf("active client result: %+v", reply)
			}
			cancelActiveServer()
			if err := computeAwait(t, activeExited); !errors.Is(err, context.Canceled) {
				t.Fatalf("active server handler did not observe cancellation: %v", err)
			}
			ackErr := computeAwait(t, ack)
			ackDone = true
			if ackErr != nil {
				t.Fatal(ackErr)
			}
			if stats := f.server.Stats(); stats.Active != 0 || stats.QueueDepth != 0 || stats.Completed != 0 || primary.calls.Load() != 1 {
				t.Fatalf("cancel leaked guard or queue: %+v codec calls=%d", stats, primary.calls.Load())
			}
			freshCtx, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			if reply := computeAwait(t, f.execute(f.request(t, freshCtx, "after-update", raw), raw)); reply.err != nil || reply.status != http.StatusForbidden {
				t.Fatalf("old authority/credential survived update: %+v", reply)
			}
		})
	}
}

func TestComputeGuardTimeoutInterruptsIncompleteHTTPBody(t *testing.T) {
	entered := make(chan struct{}, 1)
	f := newGuardedCompute(t, gzip(t), func(cfg *compute.ServerConfig) {
		cfg.Timeout = 60 * time.Millisecond
		authorize := cfg.Authorize
		cfg.Authorize = func(r *http.Request, job compute.Job) error {
			err := authorize(r, job)
			entered <- struct{}{}
			return err
		}
	}, nil)
	raw := bytes.Repeat([]byte("incomplete body"), 1024)
	r := f.request(t, context.Background(), "slow-body", raw)
	var wire bytes.Buffer
	if err := r.Write(&wire); err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", strings.TrimPrefix(f.http.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	header := bytes.Index(wire.Bytes(), []byte("\r\n\r\n")) + 4
	if header < 4 {
		t.Fatal("missing HTTP header boundary")
	}
	if _, err := conn.Write(wire.Bytes()[:header+1]); err != nil {
		t.Fatal(err)
	}
	computeAwait(t, entered)
	ack := f.revoke(context.Background())
	computeAssertWaiting(t, ack)
	if err := computeAwait(t, ack); err != nil {
		t.Fatal(err)
	}
	if stats := f.server.Stats(); stats.Active != 0 || stats.QueueDepth != 0 || stats.Completed != 0 {
		t.Fatalf("slow body kept revoked request active: %+v", stats)
	}
}

type guardRawMarkerCodec struct{ entered chan struct{} }

func (*guardRawMarkerCodec) Name() string { return "gzip" }
func (c *guardRawMarkerCodec) Encode(_ context.Context, raw []byte, _ io.Writer) (codec.Stats, error) {
	close(c.entered)
	return codec.Stats{Name: "raw", RawSize: int64(len(raw)), StoredSize: int64(len(raw))}, nil
}
func (*guardRawMarkerCodec) Decode(context.Context, io.Reader, io.Writer) error {
	return errors.New("unused")
}

func TestComputeGuardTimeoutInterruptsSlowHTTPResponse(t *testing.T) {
	primary := &guardRawMarkerCodec{entered: make(chan struct{})}
	f := newGuardedCompute(t, primary, func(cfg *compute.ServerConfig) { cfg.Timeout = 150 * time.Millisecond }, nil)
	conn, err := net.Dial("tcp", strings.TrimPrefix(f.http.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.(*net.TCPConn).SetReadBuffer(1024); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// The receiver never consumes this 8 MiB response. Its tiny TCP window
	// forces a real network write to wait while the revocation update queues.
	raw := bytes.Repeat([]byte("raw marker avoids compression"), 300000)
	request := f.request(t, context.Background(), "slow-response", raw)
	if err := request.Write(conn); err != nil {
		t.Fatal(err)
	}
	computeAwait(t, primary.entered)
	ack := f.revoke(context.Background())
	computeAssertWaiting(t, ack)
	if err := computeAwait(t, ack); err != nil {
		t.Fatal(err)
	}
	if stats := f.server.Stats(); stats.Active != 0 || stats.QueueDepth != 0 || stats.Completed != 0 || stats.Failed == 0 {
		t.Fatalf("slow receiver kept revoked request active: %+v", stats)
	}
}
