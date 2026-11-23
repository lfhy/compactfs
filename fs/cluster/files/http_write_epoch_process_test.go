package files

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// This fixture has one Meta service, three loopback Data services, disk-backed
// placement/namespace databases, and a separate Local object store per Data
// service. It does not exercise a Meta quorum or multiple physical machines.
type epochProcessFixture struct {
	server     *Server
	http       *httptest.Server
	clients    []*Client
	storage    *core.FileSystem
	store      *clusterstore.Store
	dataClient *clusterdata.Client
	data       []*clusterdata.Server
	dataHTTP   []*httptest.Server
	closed     bool
}

func newEpochProcessFixture(t *testing.T, root string) *epochProcessFixture {
	t.Helper()
	f := &epochProcessFixture{}
	t.Cleanup(func() {
		if err := f.close(); err != nil {
			t.Error("close disk-backed epoch fixture failed")
		}
	})
	keys := make(map[string]cluster.NodeKeys)
	for i, id := range []string{"meta", "d0", "d1", "d2"} {
		keys[id] = cluster.NodeKeys{
			TokenKey: strings.Repeat(fmt.Sprint(i)+"t", 32), SecretKey: strings.Repeat(fmt.Sprint(i)+"s", 32), ReceiptKey: strings.Repeat(fmt.Sprint(i)+"r", 32),
		}
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "epoch-process", Incarnation: "fixture-v1", Nodes: keys})
	if err != nil {
		t.Fatal("create test authority failed")
	}
	var members []clusterstore.Member
	for _, id := range []string{"d0", "d1", "d2"} {
		objects, err := backend.NewLocal(filepath.Join(root, id, "objects"))
		if err != nil {
			t.Fatal("open local data backend failed")
		}
		key := keys[id]
		data, err := clusterdata.NewServer(clusterdata.ServerConfig{
			NodeID: id, StorageIncarnation: "disk", Backend: objects, StagingDir: filepath.Join(root, id, "staging"),
			Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
				_, err := authority.VerifyRequest(r, tr.NodeID, string(op), clusterdata.TransferObject(tr))
				return err
			},
			SignReceipt: func(r clusterdata.Receipt) (string, error) {
				return cluster.SignReceipt(key.ReceiptKey, clusterdata.ReceiptBytes(r)), nil
			},
			SignResponse: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer, h http.Header) error {
				_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), id)
				if err != nil {
					return err
				}
				h.Set(clusterdata.ResponseSignatureHeader, cluster.SignResponseProof(secret, clusterdata.ResponseProof(r, op, tr, h, http.StatusOK)))
				return nil
			},
		})
		if err != nil {
			t.Fatal("create data service failed")
		}
		f.data = append(f.data, data)
		h := httptest.NewServer(data)
		f.dataHTTP = append(f.dataHTTP, h)
		members = append(members, clusterstore.Member{NodeID: id, StorageIncarnation: "disk", Endpoints: []string{h.URL}, Healthy: true})
	}
	f.dataClient, err = clusterdata.NewClient(clusterdata.ClientConfig{
		Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
			creds, err := authority.Issue("meta", cluster.Grant{TargetNodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "meta", UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(tr)}, Expires: time.Now().Add(time.Minute)})
			if err != nil {
				return err
			}
			return cluster.SignRequest(r, creds, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: clusterdata.TransferObject(tr), RequestID: "epoch-process-meta"})
		},
		VerifyReceipt: func(r clusterdata.Receipt) error {
			return cluster.VerifyReceipt(keys[r.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
		},
	})
	if err != nil {
		t.Fatal("create data client failed")
	}
	f.store, err = clusterstore.Open(clusterstore.Config{Path: filepath.Join(root, "placement.db"), Nodes: func() []clusterstore.Member { return members }, Client: f.dataClient})
	if err != nil {
		t.Fatal("open disk placement index failed")
	}
	encoder, err := chunk.CPUCodec("raw")
	if err != nil {
		t.Fatal("initialize raw codec failed")
	}
	f.storage, err = core.New(core.Config{
		Metadata: &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt},
		Chunks:   &chunk.Store{Backend: f.store, Codec: encoder}, ChunkSize: 64 << 10,
		Read: &core.ReadConfig{Workers: 1}, Workers: 1, WriteQueue: 4,
	})
	if err != nil {
		t.Fatal("open disk namespace failed")
	}
	f.server, err = NewServer(ServerConfig{
		FileSystem: f.storage, Store: f.store, DataKeys: keys, Encoder: "raw", Authority: authority,
		ClusterID: "epoch-process", NodeID: "meta", PlanTTL: 2 * time.Minute,
		Keys: map[string]cluster.Identity{"writer": {Principal: "writer", SecretAccessKey: integrationSecret, Roles: []string{"client"}}},
	})
	if err != nil {
		t.Fatal("create file service failed")
	}
	f.http = httptest.NewServer(f.server)
	return f
}

func (f *epochProcessFixture) close() error {
	if f.closed {
		return nil
	}
	f.closed = true
	var failed bool
	for _, c := range f.clients {
		failed = c.Close() != nil || failed
	}
	if f.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		failed = f.server.Close(ctx) != nil || failed
		cancel()
	}
	if f.http != nil {
		f.http.Close()
	}
	if f.storage != nil {
		failed = f.storage.Close() != nil || failed
	}
	if f.store != nil {
		failed = f.store.Close() != nil || failed
	}
	if f.dataClient != nil {
		f.dataClient.Close()
	}
	for _, h := range f.dataHTTP {
		h.Close()
	}
	for _, s := range f.data {
		failed = s.Close() != nil || failed
	}
	if failed {
		return fmt.Errorf("fixture close failed")
	}
	return nil
}

func (f *epochProcessFixture) dial(t *testing.T, ctx context.Context) *Client {
	t.Helper()
	// The upload context expires before the Expect fallback. Therefore a first
	// body byte accepted by this transport implies the server sent 100 Continue
	// after reaching its real HTTP body read.
	transport := &http.Transport{ExpectContinueTimeout: 2 * time.Minute}
	c, err := Dial(ctx, ClientConfig{Server: f.http.URL, ClusterID: "epoch-process", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret, HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatal("dial file service failed")
	}
	f.clients = append(f.clients, c)
	if !c.info.Direct {
		t.Fatal("fixture did not negotiate direct writes")
	}
	return c
}

func epochProcessPayload(seed byte) []byte {
	p := make([]byte, 12<<10)
	for i := range p {
		p[i] = seed + byte((i*31)%251)
	}
	return p
}

// The helper receives only the loopback endpoint and inode through its
// environment. The existing fixed test identity is compiled into both test
// processes and never appears in arguments, environment, or diagnostics.
func TestHTTPWriteEpochProcessChild(t *testing.T) {
	if os.Getenv("COMPACTFS_EPOCH_WRITER_HELPER") != "1" {
		return
	}
	status := os.NewFile(3, "epoch-child-status")
	if status == nil {
		t.Fatal("child status pipe unavailable")
	}
	defer status.Close()
	step := func() { _, _ = io.WriteString(status, ".") }
	step()
	inode, err := strconv.ParseUint(os.Getenv("COMPACTFS_EPOCH_WRITER_INODE"), 10, 64)
	if err != nil || inode == 0 {
		t.Fatal("invalid child inode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	c, err := Dial(ctx, ClientConfig{Server: os.Getenv("COMPACTFS_EPOCH_WRITER_SERVER"), ClusterID: "epoch-process", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret})
	if err != nil || !c.info.Direct {
		t.Fatal("child direct dial failed")
	}
	step()
	file, err := c.OpenData(ctx, inode)
	if err != nil {
		t.Fatal("child open failed")
	}
	step()
	payload := epochProcessPayload(91)
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatal("child direct write failed")
	}
	step()
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal("child backend sync failed")
	}
	step()
	if err := file.Close(ctx); err != nil {
		t.Fatal("child file close failed")
	}
	if err := c.Close(); err != nil {
		t.Fatal("child client close failed")
	}
	step()
}

func runEpochProcessWriter(t *testing.T, ctx context.Context, endpoint string, inode uint64) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal("find test executable failed")
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal("create child status pipe failed")
	}
	defer reader.Close()
	defer writer.Close()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestHTTPWriteEpochProcessChild$", "-test.count=1")
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "COMPACTFS_EPOCH_WRITER_") {
			cmd.Env = append(cmd.Env, e)
		}
	}
	cmd.Env = append(cmd.Env, "COMPACTFS_EPOCH_WRITER_HELPER=1", "COMPACTFS_EPOCH_WRITER_SERVER="+endpoint, "COMPACTFS_EPOCH_WRITER_INODE="+strconv.FormatUint(inode, 10))
	cmd.ExtraFiles = []*os.File{writer}
	// Never relay child output: even an unexpected transport error must not
	// print credentials or the child's complete arguments.
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal("start writer child failed")
	}
	_ = writer.Close()
	err = cmd.Wait() // CommandContext kills only this child on timeout.
	progress, readErr := io.ReadAll(io.LimitReader(reader, 16))
	if err != nil || readErr != nil || string(progress) != "......" {
		t.Fatalf("writer child did not complete: milestones=%d timeout=%t", len(progress), ctx.Err() != nil)
	}
}

func requireEpochProcessContent(t *testing.T, ctx context.Context, file core.DataFile, want []byte) {
	t.Helper()
	attr, err := file.Stat(ctx)
	if err != nil || attr.Size != int64(len(want)) {
		t.Fatal("file size or stat incorrect")
	}
	got := make([]byte, len(want))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatal("file content does not match completed direct writer")
	}
}

func TestHTTPWriteEpochRejectsOldHalfUploadAfterProcessWriter(t *testing.T) {
	root := t.TempDir()
	f := newEpochProcessFixture(t, root)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	client := f.dial(t, ctx)
	file, err := client.CreateData(ctx, 1, "epoch-process-file", 0)
	if err != nil {
		t.Fatal("create file failed")
	}
	initial, stale, fresh := epochProcessPayload(7), epochProcessPayload(43), epochProcessPayload(91)
	if n, err := file.WriteAt(ctx, initial, 0); err != nil || n != len(initial) {
		t.Fatal("initial direct write failed")
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal("initial backend sync failed")
	}
	result, err := file.(*File).call(ctx, "write.plan", request{Size: int64(len(stale)), Hash: chunk.Hash(stale)})
	if err != nil || result.Plan == nil {
		t.Fatal("create old HTTP write plan failed")
	}
	p := result.Plan
	f.server.mu.Lock()
	active := f.server.plans[p.ID]
	if active == nil {
		f.server.mu.Unlock()
		t.Fatal("old plan absent before upload")
	}
	before, shared := active.writeEpoch, active.file
	f.server.mu.Unlock()
	reader, body := io.Pipe()
	t.Cleanup(func() { _ = reader.Close(); _ = body.Close() })
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, client.base+"/v1/files/"+p.ID, reader)
	if err != nil {
		t.Fatal("create old HTTP request failed")
	}
	req.ContentLength = int64(len(stale))
	req.Header.Set("Expect", "100-continue")
	if err := cluster.SignRequest(req, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: "epoch-process-old"}); err != nil {
		t.Fatal("sign old HTTP request failed")
	}
	type response struct {
		status int
		err    error
	}
	done := make(chan response, 1)
	go func() {
		resp, err := client.http.Do(req)
		if err != nil {
			done <- response{err: err}
			return
		}
		_, readErr := io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
		_ = resp.Body.Close()
		done <- response{status: resp.StatusCode, err: readErr}
	}()
	// The transport sends this byte only after the HTTP server starts reading.
	if n, err := body.Write(stale[:1]); err != nil || n != 1 {
		t.Fatal("old HTTP request did not reach its body read")
	}
	if active.mu.TryLock() {
		active.mu.Unlock()
		t.Fatal("old HTTP handler no longer owns the partial plan")
	}
	var puts [3]uint64
	for i, data := range f.data {
		puts[i] = data.Stats().Puts
	}
	childCtx, stopChild := context.WithTimeout(ctx, 45*time.Second)
	runEpochProcessWriter(t, childCtx, f.http.URL, file.Inode())
	stopChild()
	for i, data := range f.data {
		if data.Stats().Puts <= puts[i] {
			t.Fatal("child write did not reach every local data backend")
		}
	}
	f.server.mu.Lock()
	changed, live := shared.writeEpoch != before, len(f.server.leases)
	f.server.mu.Unlock()
	if !changed || live != 0 {
		t.Fatal("child direct write did not complete its lease transition")
	}
	if n, err := body.Write(stale[1:]); err != nil || n != len(stale)-1 {
		t.Fatal("finish old HTTP body failed")
	}
	if err := body.Close(); err != nil {
		t.Fatal("close old HTTP body failed")
	}
	select {
	case got := <-done:
		if got.err != nil || got.status != http.StatusGone {
			t.Fatalf("old HTTP request: status=%d, want 410", got.status)
		}
	case <-ctx.Done():
		t.Fatal("old HTTP request did not complete")
	}
	requireEpochProcessContent(t, ctx, file, fresh)
	inode := file.Inode()
	if err := file.Close(ctx); err != nil {
		t.Fatal("close original handle failed")
	}
	if err := f.close(); err != nil {
		t.Fatal("close original disk-backed services failed")
	}
	// Restart all file/Data services, both databases, and all Local backends;
	// the old process-local epoch is intentionally not treated as persistent.
	reopened := newEpochProcessFixture(t, root)
	readerClient := reopened.dial(t, ctx)
	entry, err := readerClient.Lookup(ctx, 1, "epoch-process-file")
	if err != nil || entry.Inode != inode {
		t.Fatal("lookup after restart failed")
	}
	reopenedFile, err := readerClient.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal("open after restart failed")
	}
	requireEpochProcessContent(t, ctx, reopenedFile, fresh)
	if err := reopenedFile.Close(ctx); err != nil {
		t.Fatal("close reopened handle failed")
	}
}
