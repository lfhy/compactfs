package clusterdata

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

type guardedDataFixture struct {
	gate   *cluster.PersistentGate
	rev    *cluster.RevocationGate
	keys   cluster.NodeKeys
	server *Server
	client *Client
	http   *httptest.Server
	local  *backend.Local
	stage  string
}

func newGuardedData(t *testing.T, adjust func(*ServerConfig), wrap func(http.Handler) http.Handler) *guardedDataFixture {
	t.Helper()
	keys := cluster.NodeKeys{TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}
	dir := t.TempDir()
	gate, err := cluster.OpenPersistentGate(filepath.Join(dir, "gate.json"), cluster.Config{Role: "data", ClusterID: "data-tests", NodeID: "data-a", Incarnation: "cluster-inc", AuthEpoch: 1, OwnKeys: &keys})
	if err != nil {
		t.Fatal(err)
	}
	rev, err := cluster.OpenRevocationGate(filepath.Join(dir, "revocations.db"), gate)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := &guardedDataFixture{gate: gate, rev: rev, keys: keys, local: objects, stage: t.TempDir()}
	cfg := ServerConfig{NodeID: "data-a", StorageIncarnation: "disk-a", Backend: objects, StagingDir: f.stage, RequestTimeout: 3 * time.Second,
		Guard: func(ctx context.Context, fn func() error) error {
			return gate.Guard(ctx, func() error { return rev.Guard(ctx, fn) })
		},
		Authorize: func(r *http.Request, op Operation, tr Transfer) error {
			verified, err := gate.Authority().VerifyRequest(r, tr.NodeID, string(op), TransferObject(tr))
			if err != nil {
				return err
			}
			grant := verified.Claims.Grant
			if grant.NamespaceID != tr.Descriptor.NamespaceID || grant.StorageIncarnation != tr.StorageIncarnation || grant.UploadID != tr.UploadID || grant.AttemptID != tr.AttemptID {
				return errors.New("transfer scope mismatch")
			}
			return rev.Check(grant)
		},
		SignReceipt: func(receipt Receipt) (string, error) {
			return cluster.SignReceipt(keys.ReceiptKey, ReceiptBytes(receipt)), nil
		},
		SignResponse: func(r *http.Request, op Operation, tr Transfer, h http.Header) error {
			_, secret, err := gate.Authority().VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
			if err != nil {
				return err
			}
			h.Set(ResponseSignatureHeader, cluster.SignResponseProof(secret, ResponseProof(r, op, tr, h, http.StatusOK)))
			return nil
		}}
	if adjust != nil {
		adjust(&cfg)
	}
	f.server, err = NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.server.Close() })
	var handler http.Handler = f.server
	if wrap != nil {
		handler = wrap(handler)
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/data/", handler)
	mux.Handle("/v1/authority/revocations", rev)
	f.http = httptest.NewServer(mux)
	t.Cleanup(f.http.Close)
	f.client, err = NewClient(ClientConfig{Authorize: func(r *http.Request, op Operation, tr Transfer) error {
		credentials, err := gate.Authority().Issue("alice", cluster.Grant{NamespaceID: tr.Descriptor.NamespaceID, TargetNodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "plan", UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{TransferObject(tr)}, Expires: time.Now().Add(time.Minute), OriginAccessKeyID: "user-ak", CredentialRevision: 1})
		if err != nil {
			return err
		}
		return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: TransferObject(tr), RequestID: "request"})
	}, VerifyResponse: func(resp *http.Response, op Operation, tr Transfer) error {
		_, secret, err := gate.Authority().VerifyCredentials(resp.Request.Header.Get(cluster.HeaderAccessKey), resp.Request.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
		if err != nil {
			return err
		}
		return VerifyResponse(secret, resp, op, tr)
	}, VerifyReceipt: func(receipt Receipt) error {
		return cluster.VerifyReceipt(keys.ReceiptKey, ReceiptBytes(receipt), receipt.Signature)
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.client.Close)
	return f
}

func (*guardedDataFixture) transfer(t *testing.T, data []byte) Transfer {
	t.Helper()
	d, err := NewScopedDescriptor("scope-a", chunk.Hash(data), int64(len(data)), "raw", data)
	if err != nil {
		t.Fatal(err)
	}
	return Transfer{Descriptor: d, NodeID: "data-a", StorageIncarnation: "disk-a", UploadID: "upload", AttemptID: "attempt"}
}

func (f *guardedDataFixture) request(t *testing.T, method string, tr Transfer, data []byte) *http.Request {
	t.Helper()
	var body io.Reader
	if method == http.MethodPut {
		body = bytes.NewReader(data)
	}
	r, err := f.client.request(context.Background(), method, f.http.URL, tr, body)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (f *guardedDataFixture) revoke() <-chan error {
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		done <- cluster.InstallRevocations(ctx, f.http.Client(), f.http.URL, f.keys, f.gate.State(), []cluster.CredentialRevocation{{Sequence: 1, AK: "user-ak", Revision: 2, Disabled: true}})
	}()
	return done
}

func dataAwait[T any](t *testing.T, done <-chan T) T {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(2 * time.Second):
		t.Fatal("guarded data operation did not finish")
		var zero T
		return zero
	}
}

func dataAssertWaiting(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("authority/revocation ACK overtook admitted transfer: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
}

func dataRawConnection(t *testing.T, f *guardedDataFixture) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(f.http.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err = conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestDataGuardOwnsSlowPUTUntilCompletionCancellationOrTimeout(t *testing.T) {
	for _, finish := range []string{"complete", "cancel", "timeout"} {
		t.Run(finish, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			entered := make(chan struct{}, 2)
			var first atomic.Bool
			f := newGuardedData(t, func(cfg *ServerConfig) {
				if finish == "timeout" {
					cfg.RequestTimeout = 250 * time.Millisecond
				}
				authorize := cfg.Authorize
				cfg.Authorize = func(r *http.Request, op Operation, tr Transfer) error {
					err := authorize(r, op, tr)
					if err == nil {
						entered <- struct{}{}
					}
					return err
				}
			}, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if first.CompareAndSwap(false, true) {
						r = r.WithContext(ctx)
					}
					next.ServeHTTP(w, r)
				})
			})
			data := bytes.Repeat([]byte("partial upload must retain its guard"), 2048)
			tr := f.transfer(t, data)
			request := f.request(t, http.MethodPut, tr, data)
			var wire bytes.Buffer
			if err := request.Write(&wire); err != nil {
				t.Fatal(err)
			}
			boundary := bytes.Index(wire.Bytes(), []byte("\r\n\r\n")) + 4
			conn := dataRawConnection(t, f)
			if _, err := conn.Write(wire.Bytes()[:boundary+1]); err != nil {
				t.Fatal(err)
			}
			dataAwait(t, entered)
			ack := f.revoke()
			dataAssertWaiting(t, ack)
			if finish == "complete" {
				if _, err := conn.Write(wire.Bytes()[boundary+1:]); err != nil {
					t.Fatal(err)
				}
				response, err := http.ReadResponse(bufio.NewReader(conn), request)
				if err != nil {
					t.Fatal(err)
				}
				var receipt Receipt
				err = json.NewDecoder(response.Body).Decode(&receipt)
				_ = response.Body.Close()
				if response.StatusCode != http.StatusOK || err != nil || receipt.Transfer != tr || cluster.VerifyReceipt(f.keys.ReceiptKey, ReceiptBytes(receipt), receipt.Signature) != nil {
					t.Fatalf("invalid durable receipt: status=%d receipt=%+v err=%v", response.StatusCode, receipt, err)
				}
			} else if finish == "cancel" {
				cancel()
			}
			if err := dataAwait(t, ack); err != nil {
				t.Fatal(err)
			}
			if stats := f.server.Stats(); stats.InFlight != 0 || stats.Puts != map[bool]uint64{true: 1}[finish == "complete"] {
				t.Fatalf("transfer/guard leak: %+v", stats)
			}
			entries, err := os.ReadDir(f.stage)
			if err != nil || len(entries) != 0 {
				t.Fatalf("staging leak: %v %v", entries, err)
			}
			if _, err := f.local.Stat(context.Background(), ObjectKey(tr.Descriptor)); finish != "complete" && !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("incomplete upload published payload: %v", err)
			}
			if response, err := f.http.Client().Do(f.request(t, http.MethodPut, tr, data)); err != nil {
				t.Fatal(err)
			} else {
				_ = response.Body.Close()
				if response.StatusCode != http.StatusForbidden {
					t.Fatalf("revoked ticket accepted after ACK: %d", response.StatusCode)
				}
			}
		})
	}
}

func TestDataGuardBoundsBlockedGETNetworkWrite(t *testing.T) {
	for _, cancelRequest := range []bool{false, true} {
		t.Run(fmt.Sprint("cancel=", cancelRequest), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			entered := make(chan struct{}, 1)
			f := newGuardedData(t, func(cfg *ServerConfig) {
				if !cancelRequest {
					cfg.RequestTimeout = 250 * time.Millisecond
				}
				authorize := cfg.Authorize
				cfg.Authorize = func(r *http.Request, op Operation, tr Transfer) error {
					err := authorize(r, op, tr)
					if op == Read && err == nil {
						entered <- struct{}{}
					}
					return err
				}
			}, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet {
						r = r.WithContext(ctx)
					}
					next.ServeHTTP(w, r)
				})
			})
			data := bytes.Repeat([]byte("raw immutable data"), 450000)
			tr := f.transfer(t, data)
			if _, err := f.client.Put(context.Background(), Node{NodeID: tr.NodeID, Endpoints: []string{f.http.URL}}, tr, bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			tr.UploadID, tr.AttemptID = "", ""
			conn := dataRawConnection(t, f)
			if err := conn.(*net.TCPConn).SetReadBuffer(1024); err != nil {
				t.Fatal(err)
			}
			if err := f.request(t, http.MethodGet, tr, nil).Write(conn); err != nil {
				t.Fatal(err)
			}
			dataAwait(t, entered)
			// No response bytes are consumed: an 8 MiB payload cannot fit the
			// receiver's small TCP window and must block a real network write.
			ack := f.revoke()
			dataAssertWaiting(t, ack)
			if cancelRequest {
				cancel()
			}
			if err := dataAwait(t, ack); err != nil {
				t.Fatal(err)
			}
			if stats := f.server.Stats(); stats.InFlight != 0 || stats.ReadBytes >= uint64(len(data)) {
				t.Fatalf("blocked GET survived cancellation/deadline: %+v", stats)
			}
		})
	}
}

func TestDataGuardAdmissionTimeoutAbortsInsteadOfImplicitSuccess(t *testing.T) {
	entered := make(chan struct{}, 1)
	f := newGuardedData(t, func(cfg *ServerConfig) {
		cfg.RequestTimeout = 30 * time.Millisecond
		cfg.Guard = func(ctx context.Context, _ func() error) error {
			entered <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
	}, nil)
	data := []byte("never admitted")
	tr := f.transfer(t, data)
	response, err := f.http.Client().Do(f.request(t, http.MethodPut, tr, data))
	dataAwait(t, entered)
	if response != nil {
		_ = response.Body.Close()
	}
	if err == nil {
		t.Fatalf("expired admission produced HTTP status %d", response.StatusCode)
	}
	if f.server.Stats().Puts != 0 {
		t.Fatal("expired admission performed upload")
	}
}

type dataGuardFlushWriter struct {
	http.ResponseWriter
	ctx     context.Context
	entered chan<- struct{}
	release <-chan struct{}
}

func (w *dataGuardFlushWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *dataGuardFlushWriter) FlushError() error {
	w.entered <- struct{}{}
	select {
	case <-w.ctx.Done():
		return w.ctx.Err()
	case <-w.release:
		return http.NewResponseController(w.ResponseWriter).Flush()
	}
}

func TestDataRevocationACKWaitsForReceiptSigningResponseSigningAndFlush(t *testing.T) {
	receiptSigning, receiptRelease := make(chan struct{}, 1), make(chan struct{})
	responseSigning, responseRelease := make(chan struct{}, 1), make(chan struct{})
	flushing, flushRelease := make(chan struct{}, 1), make(chan struct{})
	// Releasing on failure also lets httptest.Close join an outstanding handler.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newGuardedData(t, func(cfg *ServerConfig) {
		signReceipt := cfg.SignReceipt
		cfg.SignReceipt = func(receipt Receipt) (string, error) {
			receiptSigning <- struct{}{}
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-receiptRelease:
				return signReceipt(receipt)
			}
		}
		signResponse := cfg.SignResponse
		cfg.SignResponse = func(r *http.Request, op Operation, tr Transfer, h http.Header) error {
			responseSigning <- struct{}{}
			select {
			case <-r.Context().Done():
				return r.Context().Err()
			case <-responseRelease:
				return signResponse(r, op, tr, h)
			}
		}
	}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r = r.WithContext(ctx)
			next.ServeHTTP(&dataGuardFlushWriter{w, ctx, flushing, flushRelease}, r)
		})
	})
	data := []byte("a small durable receipt still needs an explicit flush")
	tr := f.transfer(t, data)
	result := make(chan error, 1)
	go func() {
		_, err := f.client.Put(ctx, Node{NodeID: tr.NodeID, Endpoints: []string{f.http.URL}}, tr, bytes.NewReader(data))
		result <- err
	}()
	dataAwait(t, receiptSigning)
	ack := f.revoke()
	dataAssertWaiting(t, ack)
	close(receiptRelease)
	dataAwait(t, responseSigning)
	dataAssertWaiting(t, ack)
	close(responseRelease)
	dataAwait(t, flushing)
	dataAssertWaiting(t, ack)
	close(flushRelease)
	if err := dataAwait(t, result); err != nil {
		t.Fatal(err)
	}
	if err := dataAwait(t, ack); err != nil {
		t.Fatal(err)
	}
}

func TestDataObjectLockQueueIsGuardedAndDeadlineBounded(t *testing.T) {
	for _, epoch := range []bool{false, true} {
		t.Run(fmt.Sprint("epoch=", epoch), func(t *testing.T) {
			entered := make(chan struct{}, 1)
			f := newGuardedData(t, func(cfg *ServerConfig) {
				cfg.RequestTimeout = 150 * time.Millisecond
				authorize := cfg.Authorize
				cfg.Authorize = func(r *http.Request, op Operation, tr Transfer) error {
					err := authorize(r, op, tr)
					entered <- struct{}{}
					return err
				}
			}, nil)
			data := []byte("a queued upload owns admission before the object lock")
			tr := f.transfer(t, data)
			unlock, err := f.server.lockObject(context.Background(), tr.Descriptor.ObjectID)
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			done := make(chan error, 1)
			go func() {
				_, err := f.client.Put(context.Background(), Node{NodeID: tr.NodeID, Endpoints: []string{f.http.URL}}, tr, bytes.NewReader(data))
				done <- err
			}()
			dataAwait(t, entered)
			var ack <-chan error
			if epoch {
				epochDone := make(chan error, 1)
				next := f.gate.State()
				next.Epoch++
				go func() { epochDone <- f.gate.Update(next) }()
				ack = epochDone
			} else {
				ack = f.revoke()
			}
			dataAssertWaiting(t, ack)
			if err := dataAwait(t, ack); err != nil {
				t.Fatal(err)
			}
			if err := dataAwait(t, done); err == nil {
				t.Fatal("expired object lock queue returned success")
			}
			if stats := f.server.Stats(); stats.InFlight != 0 || stats.Puts != 0 {
				t.Fatalf("queued upload leaked or published: %+v", stats)
			}
		})
	}
}

func TestDataRequestTimeoutDefaultsAndRejectsNegative(t *testing.T) {
	_, _, server, _ := fixture(t, []byte("default timeout"))
	if server.cfg.RequestTimeout != DefaultRequestTimeout {
		t.Fatalf("timeout=%v, want %v", server.cfg.RequestTimeout, DefaultRequestTimeout)
	}
	cfg := server.cfg
	cfg.RequestTimeout = -time.Nanosecond
	if _, err := NewServer(cfg); err == nil {
		t.Fatal("negative request timeout accepted")
	}
}
