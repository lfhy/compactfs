package clusterdata

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cluster"
)

type probeFixture struct {
	transfer    Transfer
	objects     *backend.Local
	server      *Server
	client      *Client
	stage       string
	authority   *cluster.Authority
	credentials cluster.Credentials
	receipts    atomic.Int32
}

func signedProbeFixture(t *testing.T) *probeFixture {
	t.Helper()
	transfer, objects, _, stage := fixture(t, []byte("preflight is never an upload"))
	keys := cluster.NodeKeys{TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "cluster", Incarnation: "incarnation", Nodes: map[string]cluster.NodeKeys{transfer.NodeID: keys}})
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := authority.Issue("writer", cluster.Grant{TargetNodeID: transfer.NodeID, StorageIncarnation: transfer.StorageIncarnation, Operation: string(Write), PlanID: "upload", UploadID: transfer.UploadID, AttemptID: transfer.AttemptID, Objects: []cluster.ObjectScope{TransferObject(transfer)}, Expires: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	f := &probeFixture{transfer: transfer, objects: objects, stage: stage, authority: authority, credentials: credentials}
	f.server, err = NewServer(ServerConfig{NodeID: transfer.NodeID, StorageIncarnation: transfer.StorageIncarnation, Backend: objects, StagingDir: stage, Authorize: func(r *http.Request, op Operation, tr Transfer) error {
		verified, err := authority.VerifyRequest(r, tr.NodeID, string(op), TransferObject(tr))
		if err != nil {
			return err
		}
		if verified.Claims.Grant.UploadID != tr.UploadID || verified.Claims.Grant.AttemptID != tr.AttemptID || verified.Claims.Grant.StorageIncarnation != tr.StorageIncarnation {
			return errors.New("wrong transfer identity")
		}
		return nil
	}, SignReceipt: func(Receipt) (string, error) { f.receipts.Add(1); return "durable-receipt", nil }, SignResponse: func(r *http.Request, op Operation, tr Transfer, h http.Header) error {
		_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
		if err != nil {
			return err
		}
		h.Set(ResponseSignatureHeader, cluster.SignResponseProof(secret, ResponseProof(r, op, tr, h, http.StatusOK)))
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	f.client, err = NewClient(ClientConfig{Authorize: func(r *http.Request, op Operation, tr Transfer) error {
		id, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: TransferObject(tr), RequestID: id})
	}, VerifyResponse: func(r *http.Response, op Operation, tr Transfer) error {
		return VerifyResponse(credentials.SecretAccessKey, r, op, tr)
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.client.Close)
	return f
}

func TestProbeChoosesPublicEndpointWithoutWritingObjectsOrReceipts(t *testing.T) {
	f := signedProbeFixture(t)
	public := httptest.NewServer(f.server)
	defer public.Close()
	unreachable, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	private := "http://" + unreachable.Addr().String()
	_ = unreachable.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	endpoint, err := f.client.Probe(ctx, Node{NodeID: f.transfer.NodeID, Endpoints: []string{private, public.URL}}, f.transfer)
	if err != nil || endpoint != public.URL {
		t.Fatalf("public write endpoint=%q error=%v", endpoint, err)
	}
	if stats := f.server.Stats(); stats.Gets != 0 || stats.Puts != 0 || stats.ReadBytes != 0 || stats.WrittenBytes != 0 || f.receipts.Load() != 0 {
		t.Fatalf("preflight mutated transfer state: %+v", stats)
	}
	objects, err := f.objects.List(ctx, "")
	if err != nil || len(objects) != 0 {
		t.Fatalf("preflight published objects: %d %v", len(objects), err)
	}
	entries, err := os.ReadDir(f.stage)
	if err != nil || len(entries) != 0 {
		t.Fatalf("preflight created staging files: %d %v", len(entries), err)
	}
	if _, err := f.client.Put(ctx, Node{NodeID: f.transfer.NodeID, Endpoints: []string{endpoint}}, f.transfer, bytes.NewReader([]byte("preflight is never an upload"))); err != nil {
		t.Fatal(err)
	}
	if f.server.Stats().Puts != 1 || f.receipts.Load() != 1 {
		t.Fatal("selected endpoint did not receive exactly one upload")
	}
}

func TestProbeRejectsFastInvalidSignatureBeforeSelectingSlowerAuthenticEndpoint(t *testing.T) {
	f := signedProbeFixture(t)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := httptest.NewRecorder()
		f.server.ServeHTTP(recorder, r)
		for key, values := range recorder.Header() {
			w.Header()[key] = append([]string(nil), values...)
		}
		w.Header().Set(ResponseSignatureHeader, "invalid")
		w.WriteHeader(recorder.Code)
	}))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(20 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			f.server.ServeHTTP(w, r)
		case <-r.Context().Done():
		}
	}))
	defer good.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	endpoint, err := f.client.Probe(ctx, Node{NodeID: f.transfer.NodeID, Endpoints: []string{bad.URL, good.URL}}, f.transfer)
	if err != nil || endpoint != good.URL {
		t.Fatalf("unsigned endpoint won: %q error=%v", endpoint, err)
	}
	if len(f.client.slots) != 0 {
		t.Fatal("probe retained its bounded concurrency slot")
	}
}

func TestProbeCancelsLosingRequestAndCallerCancellationReleasesWorkers(t *testing.T) {
	for _, winner := range []bool{false, true} {
		t.Run(fmt.Sprint(winner), func(t *testing.T) {
			f := signedProbeFixture(t)
			started := make(chan struct{})
			canceled := make(chan struct{})
			var startOnce, cancelOnce sync.Once
			blocked := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				startOnce.Do(func() { close(started) })
				<-r.Context().Done()
				cancelOnce.Do(func() { close(canceled) })
			}))
			defer blocked.Close()
			var second *httptest.Server
			endpoints := []string{blocked.URL}
			if winner {
				second = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					select {
					case <-started:
						f.server.ServeHTTP(w, r)
					case <-r.Context().Done():
					}
				}))
				defer second.Close()
				endpoints = append(endpoints, second.URL)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if !winner {
				go func() { <-started; cancel() }()
			}
			endpoint, err := f.client.Probe(ctx, Node{NodeID: f.transfer.NodeID, Endpoints: endpoints}, f.transfer)
			if winner && (err != nil || endpoint != second.URL) {
				t.Fatalf("probe winner=%q error=%v", endpoint, err)
			}
			if !winner && !errors.Is(err, context.Canceled) {
				t.Fatalf("probe cancellation=%v", err)
			}
			select {
			case <-canceled:
			case <-time.After(time.Second):
				t.Fatal("probe abandoned a losing HTTP request")
			}
			if len(f.client.slots) != 0 {
				t.Fatal("probe leaked its slot")
			}
		})
	}
}

func TestProbeForwardingRetainsWriteScopeAndSignedTransfer(t *testing.T) {
	f := signedProbeFixture(t)
	data := httptest.NewServer(f.server)
	defer data.Close()
	var authorized atomic.Int32
	forward, err := NewForwarder(ForwardConfig{Resolve: func(id string) (Node, error) { return Node{NodeID: id, Endpoints: []string{data.URL}}, nil }, Authorize: func(r *http.Request, op Operation, tr Transfer) error {
		if r.Method != http.MethodHead || op != Write || tr != f.transfer {
			return errors.New("wrong preflight scope")
		}
		authorized.Add(1)
		_, err := f.authority.VerifyRequest(r, tr.NodeID, string(op), TransferObject(tr))
		return err
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer forward.Close()
	gateway := httptest.NewServer(forward)
	defer gateway.Close()
	endpoint := gateway.URL + "/nodes/" + f.transfer.NodeID
	got, err := f.client.Probe(context.Background(), Node{NodeID: f.transfer.NodeID, Endpoints: []string{endpoint}}, f.transfer)
	if err != nil || got != endpoint || authorized.Load() != 1 {
		t.Fatalf("forwarded probe=%q error=%v auth=%d", got, err, authorized.Load())
	}
	if f.server.Stats().Puts != 0 || f.receipts.Load() != 0 {
		t.Fatal("forwarded HEAD mutated storage")
	}
}

func TestProbeRejectsChangedTransferAndReadOnlyCredentials(t *testing.T) {
	f := signedProbeFixture(t)
	changed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := httptest.NewRecorder()
		f.server.ServeHTTP(recorder, r)
		for key, values := range recorder.Header() {
			w.Header()[key] = append([]string(nil), values...)
		}
		wrong := f.transfer
		wrong.AttemptID = "other-attempt"
		echoed, _ := encodeHeader(wrong)
		w.Header().Set(TransferHeader, echoed)
		w.WriteHeader(recorder.Code)
	}))
	defer changed.Close()
	if _, err := f.client.Probe(context.Background(), Node{NodeID: f.transfer.NodeID, Endpoints: []string{changed.URL}}, f.transfer); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("probe accepted different transfer echo: %v", err)
	}
	read, err := f.authority.Issue("reader", cluster.Grant{TargetNodeID: f.transfer.NodeID, StorageIncarnation: f.transfer.StorageIncarnation, Operation: string(Read), PlanID: "read", Objects: []cluster.ObjectScope{TransferObject(f.transfer)}, Expires: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewClient(ClientConfig{Authorize: func(r *http.Request, _ Operation, tr Transfer) error {
		return cluster.SignRequest(r, read, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(Read), Object: TransferObject(tr), RequestID: "read-only-probe"})
	}, VerifyResponse: func(*http.Response, Operation, Transfer) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data := httptest.NewServer(f.server)
	defer data.Close()
	if _, err := reader.Probe(context.Background(), Node{NodeID: f.transfer.NodeID, Endpoints: []string{data.URL}}, f.transfer); err == nil {
		t.Fatal("read-only credentials authorized a write preflight")
	}
	if f.server.Stats().Puts != 0 || f.receipts.Load() != 0 {
		t.Fatal("rejected preflight mutated storage")
	}
}
