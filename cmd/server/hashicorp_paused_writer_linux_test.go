//go:build linux

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

const hashicorpPausedCrashRootEnv = "CPFS_HASHICORP_PAUSED_CRASH_ROOT"

type hashicorpPausedCrashRequest struct {
	Endpoint    string `json:"endpoint"`
	Credentials string `json:"credentials"`
	Name        string `json:"name"`
	Label       string `json:"label"`
}

type hashicorpPausedCrashWitness struct {
	Inode     uint64                 `json:"inode"`
	Baseline  []byte                 `json:"baseline"`
	Paused    []byte                 `json:"paused"`
	Record    writerlease.Record     `json:"record"`
	Before    writerlease.ListResult `json:"before"`
	Published chunk.Ref              `json:"published"`
	Name      string                 `json:"name"`
	Label     string                 `json:"label"`
}

// These private wire views exercise the existing RPC protocol. They expose no
// product testing API and deliberately leave each mutating call single-attempt.
type hashicorpWriterRequest struct {
	Session    string                  `json:"session"`
	Handle     string                  `json:"handle,omitempty"`
	Inode      uint64                  `json:"inode,omitempty"`
	Lease      string                  `json:"lease,omitempty"`
	LeaseEpoch uint64                  `json:"lease_epoch,omitempty"`
	LeaseFence uint64                  `json:"lease_fence,omitempty"`
	Offset     int64                   `json:"offset,omitempty"`
	Size       int64                   `json:"size,omitempty"`
	Descriptor *clusterdata.Descriptor `json:"descriptor,omitempty"`
	Reference  chunk.Ref               `json:"reference,omitempty"`
	ObjectID   string                  `json:"object_id,omitempty"`
	Receipts   []clusterdata.Receipt   `json:"receipts,omitempty"`
	Contents   []hashicorpWriterProbe  `json:"contents,omitempty"`
}

type hashicorpWriterProbe struct {
	Hash    string `json:"hash"`
	RawSize int64  `json:"raw_size"`
}

type hashicorpWriterPlan struct {
	ID         string    `json:"id"`
	LeaseEpoch uint64    `json:"lease_epoch"`
	LeaseFence uint64    `json:"lease_fence"`
	Expires    time.Time `json:"expires"`
	Version    string    `json:"version"`
	Size       int64     `json:"size"`
	Index      int       `json:"index"`
	Ref        chunk.Ref `json:"ref"`
}

type hashicorpWriterObject struct {
	ID       string    `json:"id"`
	Ref      chunk.Ref `json:"ref"`
	Existing bool      `json:"existing"`
	Grants   []struct {
		Node        clusterdata.Node     `json:"node"`
		Transfer    clusterdata.Transfer `json:"transfer"`
		Credentials cluster.Credentials  `json:"credentials"`
	} `json:"grants"`
}

type hashicorpWriterReply struct {
	Errno   uint32                  `json:"errno"`
	Message string                  `json:"message"`
	Handle  string                  `json:"handle"`
	Direct  *hashicorpWriterPlan    `json:"direct"`
	Object  *hashicorpWriterObject  `json:"object"`
	Objects []hashicorpWriterObject `json:"objects"`
}

func hashicorpWriterCall(ctx context.Context, rpc *cluster.RPCClient, method string, request hashicorpWriterRequest) (hashicorpWriterReply, error) {
	var reply hashicorpWriterReply
	if err := rpc.Call(ctx, method, request, &reply); err != nil {
		return reply, err
	}
	if reply.Errno != 0 {
		return reply, fmt.Errorf("%s: %w", reply.Message, syscall.Errno(reply.Errno))
	}
	return reply, nil
}

type hashicorpPausedWriter struct {
	identity, admin, meta cluster.Config
	http                  *http.Client
	root, name            string
	inode                 uint64
	baseline, paused      []byte
	record                writerlease.Record
	before                writerlease.ListResult
	published             chunk.Ref
	objectID              string
	receipts              []clusterdata.Receipt
	rpc                   *cluster.RPCClient
	request               hashicorpWriterRequest
}

func prepareHashiCorpPausedWriter(t *testing.T, ctx context.Context, endpoint, credentials, root string, httpClient *http.Client) *hashicorpPausedWriter {
	t.Helper()
	return prepareNamedHashiCorpPausedWriter(t, ctx, endpoint, credentials, root, httpClient, "netns-paused-writer.bin", "netns-paused")
}

func prepareNamedHashiCorpPausedWriter(t *testing.T, ctx context.Context, endpoint, credentials, root string, httpClient *http.Client, name, label string) *hashicorpPausedWriter {
	t.Helper()
	load := func(name string) cluster.Config {
		config, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return config
	}
	p := &hashicorpPausedWriter{identity: load("client"), admin: load("admin"), meta: load("meta-1"), http: httpClient, root: root,
		name: name, baseline: metaRestartPayload(label+"-baseline", 4096), paused: metaRestartPayload(label+"-uncommitted", 4096)}
	client := p.filesClient(t, ctx, endpoint)
	writeMetaRestartFile(t, ctx, client, p.name, p.baseline)
	entry, err := client.Lookup(ctx, 1, p.name)
	if err != nil {
		t.Fatal(err)
	}
	p.inode = entry.Inode
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	rpc, request := p.openWriter(t, ctx, endpoint)
	plan, published := p.publish(t, ctx, rpc, request, p.paused)
	p.published = published
	// publish receives its request by value. Keep the original live connection
	// and explicitly complete its token for later native-admission checks.
	p.rpc, p.request = rpc, request
	p.request.Lease, p.request.LeaseEpoch, p.request.LeaseFence, p.request.Reference = plan.ID, plan.LeaseEpoch, plan.LeaseFence, published
	p.before = p.list(t, ctx, endpoint, request.Session)
	if len(p.before.Leases) != 1 {
		t.Fatalf("paused writer must have exactly one durable lease: %+v", p.before)
	}
	p.record = p.before.Leases[0]
	r := p.record
	if r.ID != plan.ID || r.Epoch != plan.LeaseEpoch || r.Fence != plan.LeaseFence || p.before.Fence != r.Fence ||
		r.NamespaceID != p.identity.NamespaceID || r.FileID != p.inode || r.WriterID != "client" || r.SessionID != request.Session ||
		r.HandleID != request.Handle || r.Start != 0 || r.End != int64(len(p.paused)) || r.Exclusive || !r.Expires.Equal(plan.Expires) {
		t.Fatalf("paused plan and complete durable token disagree: plan=%+v record=%+v list=%+v", plan, r, p.before)
	}
	if time.Until(r.Expires) < 15*time.Second {
		t.Fatalf("paused token has insufficient time for pre-expiry fencing: expires=%s remaining=%v", r.Expires, time.Until(r.Expires))
	}
	p.evidence(t, "paused-writer-before.json", p.before)
	// Publishing the RF3 object must leave the namespace mapping untouched.
	client = p.filesClient(t, ctx, endpoint)
	readMetaRestartFile(t, ctx, client, p.name, p.baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("paused writer: inode=%d record=%+v RF3 object=%s; namespace still contains baseline", p.inode, r, published.Hash)
	return p
}

// TestHashiCorpPausedWriterCrashHelper is the child half of the crash
// composition. It publishes one real RF3 object through the product Meta and
// leaves the namespace mapping uncommitted, fsyncs the exact durable witness,
// then SIGKILLs itself. No cleanup or deferred close runs afterwards.
func TestHashiCorpPausedWriterCrashHelper(t *testing.T) {
	root := os.Getenv(hashicorpPausedCrashRootEnv)
	if root == "" {
		t.Skip("run through prepareHashiCorpPausedCrash")
	}
	raw, err := os.ReadFile(filepath.Join(root, "crash-request.json"))
	if err != nil {
		t.Fatal(err)
	}
	var request hashicorpPausedCrashRequest
	if err := json.Unmarshal(raw, &request); err != nil {
		t.Fatal(err)
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	p := prepareNamedHashiCorpPausedWriter(t, ctx, request.Endpoint, request.Credentials, root, clientHTTP, request.Name, request.Label)
	witness := hashicorpPausedCrashWitness{
		Inode: p.inode, Baseline: p.baseline, Paused: p.paused, Record: p.record, Before: p.before, Published: p.published,
		Name: p.name, Label: request.Label,
	}
	raw, err = json.Marshal(witness)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "crash-witness.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	// Owner crash: no fixture/defer/Close runs after this point.
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-make(chan struct{})
}

// prepareHashiCorpPausedCrash runs the child publisher above on the real
// product endpoint, proves it died by SIGKILL, and reconstructs only the
// durable witness in the parent. The reconstructed type carries no live plan
// or connection from the dead process.
func prepareHashiCorpPausedCrash(t *testing.T, root, endpoint, credentials string, clientHTTP *http.Client, name, label string) *hashicorpPausedWriter {
	t.Helper()
	requestRaw, err := json.Marshal(hashicorpPausedCrashRequest{Endpoint: endpoint, Credentials: credentials, Name: name, Label: label})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "crash-request.json"), requestRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestHashiCorpPausedWriterCrashHelper$", "-test.count=1", "-test.timeout=90s")
	command.Env = append(os.Environ(), hashicorpPausedCrashRootEnv+"="+root)
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("crash helper returned normally: %s", output)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("crash helper did not exit: %v: %s", err, output)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("crash helper exit=%v, want SIGKILL: %s", status, output)
	}
	raw, err := os.ReadFile(filepath.Join(root, "crash-witness.json"))
	if err != nil {
		t.Fatalf("crash witness: %v: %s", err, output)
	}
	var witness hashicorpPausedCrashWitness
	if err := json.Unmarshal(raw, &witness); err != nil {
		t.Fatal(err)
	}
	load := func(name string) cluster.Config {
		config, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return config
	}
	p := &hashicorpPausedWriter{identity: load("client"), admin: load("admin"), meta: load("meta-1"), http: clientHTTP, root: root,
		name: witness.Name, inode: witness.Inode, baseline: witness.Baseline, paused: witness.Paused, record: witness.Record,
		before: witness.Before, published: witness.Published}
	if p.name != name || len(p.before.Leases) != 1 || p.before.Leases[0] != p.record || p.record.ID == "" || p.published.Hash == "" {
		t.Fatalf("crash witness is not one complete published lease: name=%q record=%+v before=%+v published=%+v", p.name, p.record, p.before, p.published)
	}
	t.Logf("paused writer crashed after RF3 publish: pid witness, inode=%d lease=%s object=%s", p.inode, p.record.ID, p.published.Hash)
	return p
}

func (p *hashicorpPausedWriter) crashOrphanDescriptor(t *testing.T) clusterdata.Descriptor {
	t.Helper()
	descriptor, err := clusterdata.NewScopedDescriptor(p.identity.NamespaceID, p.published.Hash, p.published.RawSize, p.published.Codec, p.paused)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.RawHash != p.published.Hash || descriptor.RawSize != int64(len(p.paused)) || descriptor.EncodedSize != p.published.StoredSize {
		t.Fatalf("published ref and crash payload descriptor disagree: ref=%+v descriptor=%+v", p.published, descriptor)
	}
	return descriptor
}

// assertHashiCorpOrphanRetained proves the crashed writer's immutable object
// and descriptor are physically present on every RF3 member. It is the
// negative companion to the offline Store.GC sweep: while online GC remains
// gated, an unreferenced publication must stay byte-intact rather than vanish
// or be mistaken for a committed mapping.
func assertHashiCorpOrphanRetained(t *testing.T, dataRoots []string, descriptor clusterdata.Descriptor) {
	t.Helper()
	objectKey := filepath.FromSlash(clusterdata.ObjectKey(descriptor))
	descriptorKey := filepath.FromSlash("clusterdata/v1/descriptors/" + descriptor.ObjectID + ".json")
	for _, root := range dataRoots {
		for _, key := range []string{objectKey, descriptorKey} {
			info, err := os.Lstat(filepath.Join(root, "objects", key))
			if err != nil {
				t.Fatalf("%s lost unpublished orphan %s: %v", root, key, err)
			}
			if info.Size() == 0 {
				t.Fatalf("%s retained empty unpublished orphan %s", root, key)
			}
		}
	}
}

// assertHashiCorpOrphanRemoved proves an online GC physically deleted the
// crashed writer's unpublished RF3 object and descriptor from every member. It
// is the positive composition of the fence sweep with
// assertHashiCorpOrphanRetained, which stays the honest negative for a Meta
// that starts without online GC.
func assertHashiCorpOrphanRemoved(t *testing.T, dataRoots []string, descriptor clusterdata.Descriptor) {
	t.Helper()
	objectKey := filepath.FromSlash(clusterdata.ObjectKey(descriptor))
	descriptorKey := filepath.FromSlash("clusterdata/v1/descriptors/" + descriptor.ObjectID + ".json")
	for _, root := range dataRoots {
		for _, key := range []string{objectKey, descriptorKey} {
			if _, err := os.Lstat(filepath.Join(root, "objects", key)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s still contains a swept orphan %s: %v", root, key, err)
			}
		}
	}
}

func (p *hashicorpPausedWriter) filesClient(t *testing.T, ctx context.Context, endpoint string) *clusterfs.Client {
	t.Helper()
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: endpoint, DataRoute: "direct", HTTPClient: p.http,
		ClusterID: p.identity.ClusterID, NodeID: p.identity.MetaNodeID, AccessKeyID: p.identity.AccessKeyID, SecretAccessKey: p.identity.SecretAccessKey})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func (p *hashicorpPausedWriter) dial(t *testing.T, ctx context.Context, endpoint string, identity cluster.Config) *cluster.RPCClient {
	t.Helper()
	config := identity.RPCConfig()
	config.HTTPClient = p.http
	rpc, err := cluster.DialRPC(ctx, endpoint+"/v1/control", config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close() })
	return rpc
}

func (p *hashicorpPausedWriter) openWriter(t *testing.T, ctx context.Context, endpoint string) (*cluster.RPCClient, hashicorpWriterRequest) {
	t.Helper()
	session, err := cluster.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	rpc := p.dial(t, ctx, endpoint, p.identity)
	request := hashicorpWriterRequest{Session: session, Inode: p.inode}
	reply, err := hashicorpWriterCall(ctx, rpc, "open", request)
	if err != nil || reply.Handle == "" {
		t.Fatalf("open paused-writer inode=%d: handle=%q err=%v", p.inode, reply.Handle, err)
	}
	request.Handle, request.Inode = reply.Handle, 0
	return rpc, request
}

// uploadPrepared performs direct.begin -> prepare -> three RF3 PUTs and
// returns the immutable object identity without calling direct.publish. The
// caller either publishes it separately or lets direct.publish_commit place it
// and commit its namespace mapping in one Authority range.
func (p *hashicorpPausedWriter) uploadPrepared(t *testing.T, ctx context.Context, rpc *cluster.RPCClient, request hashicorpWriterRequest, raw []byte) (hashicorpWriterPlan, string, []clusterdata.Receipt, chunk.Ref) {
	t.Helper()
	request.Size = int64(len(raw))
	begin, err := hashicorpWriterCall(ctx, rpc, "direct.begin", request)
	if err != nil || begin.Direct == nil || begin.Direct.ID == "" {
		t.Fatalf("direct.begin: reply=%+v err=%v", begin, err)
	}
	plan := *begin.Direct
	request.Lease, request.LeaseEpoch, request.LeaseFence = plan.ID, plan.LeaseEpoch, plan.LeaseFence
	descriptor, err := clusterdata.NewScopedDescriptor(p.identity.NamespaceID, chunk.Hash(raw), int64(len(raw)), "raw", raw)
	if err != nil {
		t.Fatal(err)
	}
	request.Descriptor = &descriptor
	request.Reference = chunk.Ref{Hash: descriptor.RawHash, RawSize: descriptor.RawSize, StoredSize: descriptor.EncodedSize, Codec: descriptor.Codec}
	prepared, err := hashicorpWriterCall(ctx, rpc, "direct.prepare", request)
	if err != nil || prepared.Object == nil || prepared.Object.Existing || len(prepared.Object.Grants) != 3 {
		t.Fatalf("direct.prepare requires a new RF3 object: reply=%+v err=%v", prepared, err)
	}
	object := prepared.Object
	seen := map[string]bool{}
	var receipts []clusterdata.Receipt
	for _, grant := range object.Grants {
		if seen[grant.Node.NodeID] || grant.Transfer.Descriptor != descriptor || grant.Transfer.UploadID == "" || grant.Transfer.AttemptID == "" {
			t.Fatalf("invalid or repeated RF3 grant: node=%s transfer=%+v", grant.Node.NodeID, grant.Transfer)
		}
		seen[grant.Node.NodeID] = true
		dataClient, err := clusterdata.NewClient(clusterdata.ClientConfig{HTTPClient: p.http,
			Authorize: func(r *http.Request, op clusterdata.Operation, transfer clusterdata.Transfer) error {
				id, err := cluster.NewSecret()
				if err != nil {
					return err
				}
				return cluster.SignRequest(r, grant.Credentials, cluster.RequestScope{TargetNodeID: transfer.NodeID, Operation: string(op), Object: clusterdata.TransferObject(transfer), RequestID: id})
			},
			VerifyResponse: func(r *http.Response, op clusterdata.Operation, transfer clusterdata.Transfer) error {
				return clusterdata.VerifyResponse(grant.Credentials.SecretAccessKey, r, op, transfer)
			},
			VerifyReceipt: func(receipt clusterdata.Receipt) error {
				key, ok := p.meta.NodeKeys[receipt.NodeID]
				if !ok {
					return fmt.Errorf("unknown receipt node %s", receipt.NodeID)
				}
				return cluster.VerifyReceipt(key.ReceiptKey, clusterdata.ReceiptBytes(receipt), receipt.Signature)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := dataClient.Put(ctx, grant.Node, grant.Transfer, bytes.NewReader(raw))
		dataClient.Close()
		if err != nil {
			t.Fatalf("RF3 PUT node=%s: %v", grant.Node.NodeID, err)
		}
		receipts = append(receipts, receipt)
	}
	p.objectID = object.ID
	p.receipts = append([]clusterdata.Receipt(nil), receipts...)
	ref := chunk.Ref{Hash: descriptor.RawHash, RawSize: descriptor.RawSize, StoredSize: descriptor.EncodedSize, Codec: descriptor.Codec}
	return plan, object.ID, receipts, ref
}

// publish leaves the lease and handle open; it never sends direct.commit,
// direct.abort, file.close or session.close on the paused writer's connection.
func (p *hashicorpPausedWriter) publish(t *testing.T, ctx context.Context, rpc *cluster.RPCClient, request hashicorpWriterRequest, raw []byte) (hashicorpWriterPlan, chunk.Ref) {
	t.Helper()
	plan, objectID, receipts, ref := p.uploadPrepared(t, ctx, rpc, request, raw)
	request.Lease, request.LeaseEpoch, request.LeaseFence = plan.ID, plan.LeaseEpoch, plan.LeaseFence
	request.Descriptor, request.Reference = nil, chunk.Ref{}
	request.ObjectID, request.Receipts = objectID, receipts
	published, err := hashicorpWriterCall(ctx, rpc, "direct.publish", request)
	if err != nil || published.Object == nil || published.Object.ID != objectID || !published.Object.Existing || published.Object.Ref.Hash != ref.Hash {
		t.Fatalf("direct.publish: reply=%+v err=%v", published, err)
	}
	return plan, published.Object.Ref
}

func (p *hashicorpPausedWriter) list(t *testing.T, ctx context.Context, endpoint, session string) writerlease.ListResult {
	t.Helper()
	rpc := p.dial(t, ctx, endpoint, p.admin)
	defer rpc.Close()
	var result writerlease.ListResult
	if err := rpc.Call(ctx, writerlease.MethodList, writerlease.ListRequest{Selector: writerlease.Selector{SessionID: session}, Limit: 16}, &result); err != nil {
		t.Fatalf("fresh durable writerlease.list: %v", err)
	}
	return result
}

func (p *hashicorpPausedWriter) evidence(t *testing.T, name string, value any) {
	t.Helper()
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p.root, name), append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (p *hashicorpPausedWriter) assertReplacement(t *testing.T, ctx context.Context, endpoint string) {
	t.Helper()
	after := p.list(t, ctx, endpoint, p.record.SessionID)
	p.evidence(t, "paused-writer-after-activation.json", after)
	if !time.Now().Before(p.record.Expires) || after.Fence <= p.record.Fence || after.Epoch <= p.before.Epoch || len(after.Leases) != 0 {
		t.Fatalf("replacement must fence the complete old token before its expiry: old=%+v before=%+v after=%+v now=%s", p.record, p.before, after, time.Now())
	}
	client := p.filesClient(t, ctx, endpoint)
	readMetaRestartFile(t, ctx, client, p.name, p.baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	rpc, request := p.openWriter(t, ctx, endpoint)
	request.Lease, request.LeaseEpoch, request.LeaseFence = p.record.ID, p.record.Epoch, p.record.Fence
	request.Reference = p.published
	if _, err := hashicorpWriterCall(ctx, rpc, "direct.commit", request); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("old published plan commit must be rejected with ESTALE: %v", err)
	}
	// A rejected commit must preserve the mapping as well as its error result;
	// verify before a fresh writer can overwrite and hide any partial change.
	client = p.filesClient(t, ctx, endpoint)
	readMetaRestartFile(t, ctx, client, p.name, p.baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	// The replacement has a new local handle, so ESTALE alone is not native
	// Manager.Validate evidence. The fresh durable List above proves generation
	// advancement and token removal; admission below proves immediate reuse of
	// the exact old inode/range without waiting for its TTL.
	request.Lease, request.LeaseEpoch, request.LeaseFence, request.Reference = "", 0, 0, chunk.Ref{}
	raw := metaRestartPayload("netns-replacement-committed", len(p.baseline))
	plan, reference := p.publish(t, ctx, rpc, request, raw)
	fresh := p.list(t, ctx, endpoint, request.Session)
	p.evidence(t, "paused-writer-replacement.json", fresh)
	if !time.Now().Before(p.record.Expires) || len(fresh.Leases) != 1 {
		t.Fatalf("replacement writer did not obtain the same range before old expiry: old=%+v fresh=%+v", p.record, fresh)
	}
	r := fresh.Leases[0]
	if r.ID != plan.ID || r.Epoch != plan.LeaseEpoch || r.Fence != plan.LeaseFence || r.Fence <= p.record.Fence ||
		r.Fence != fresh.Fence || r.NamespaceID != p.record.NamespaceID || r.WriterID != "client" || r.SessionID != request.Session ||
		r.HandleID != request.Handle || !r.Expires.Equal(plan.Expires) || r.FileID != p.record.FileID ||
		r.Start != p.record.Start || r.End != p.record.End || r.Exclusive != p.record.Exclusive {
		t.Fatalf("replacement plan must own the exact old range at a higher fence: old=%+v plan=%+v fresh=%+v", p.record, plan, fresh)
	}
	request.Lease, request.LeaseEpoch, request.LeaseFence, request.Reference = plan.ID, plan.LeaseEpoch, plan.LeaseFence, reference
	if _, err := hashicorpWriterCall(ctx, rpc, "direct.commit", request); err != nil {
		t.Fatalf("replacement direct.commit: %v", err)
	}
	client = p.filesClient(t, ctx, endpoint)
	readMetaRestartFile(t, ctx, client, p.name, raw)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("paused writer fenced before expiry: old_fence=%d replacement_fence=%d expires=%s now=%s; old commit ESTALE and replacement mapping readback verified", p.record.Fence, r.Fence, p.record.Expires, time.Now())
}

// assertOldSessionFenced sends the old writer's session and handle to the
// replacement leader. The new process never saw that session, so every
// handle- or lease-bound mutation must fail closed while close stays an
// idempotent orphan-lease revocation that cannot publish a mapping. Reusing
// the same session id with a fresh open is allowed because it carries the same
// authenticated principal and receives a new handle; the old handle, plan and
// object remain invalid. This is same-host real-process evidence only.
func (p *hashicorpPausedWriter) assertOldSessionFenced(t *testing.T, ctx context.Context, endpoint string) {
	t.Helper()
	rpc := p.dial(t, ctx, endpoint, p.identity)
	old := p.record
	client := p.filesClient(t, ctx, endpoint)
	entry, err := client.Lookup(ctx, 1, p.name)
	if err != nil {
		t.Fatalf("lookup before old-session probes: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	_, beginErr := hashicorpWriterCall(ctx, rpc, "direct.begin", hashicorpWriterRequest{Session: old.SessionID, Handle: old.HandleID, Offset: old.Start, Size: old.End - old.Start})
	if !errors.Is(beginErr, syscall.EBADF) {
		t.Fatalf("replacement leader accepted an old handle begin: %v", beginErr)
	}
	_, commitErr := hashicorpWriterCall(ctx, rpc, "direct.commit", hashicorpWriterRequest{Session: old.SessionID, Handle: old.HandleID, Lease: old.ID, LeaseEpoch: old.Epoch, LeaseFence: old.Fence, Reference: p.published})
	if commitErr == nil {
		t.Fatal("replacement leader committed an old published plan")
	}
	_, publishCommitErr := hashicorpWriterCall(ctx, rpc, "direct.publish_commit", hashicorpWriterRequest{Session: old.SessionID, Handle: old.HandleID, Lease: old.ID, LeaseEpoch: old.Epoch, LeaseFence: old.Fence, ObjectID: p.published.Hash, Reference: p.published})
	if publishCommitErr == nil {
		t.Fatal("replacement leader publish-committed an old published plan")
	}
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := hashicorpWriterCall(ctx, rpc, "session.close", hashicorpWriterRequest{Session: old.SessionID}); err != nil {
			t.Fatalf("replacement session.close attempt %d on unknown session: %v", attempt+1, err)
		}
	}
	after := p.list(t, ctx, endpoint, old.SessionID)
	p.evidence(t, "old-session-fenced.json", map[string]any{"old_session": old.SessionID, "old_handle": old.HandleID, "old_lease": old.ID, "old_object": p.published.Hash, "begin_err": fmt.Sprint(beginErr), "commit_err": fmt.Sprint(commitErr), "publish_commit_err": fmt.Sprint(publishCommitErr), "leases": after})
	if len(after.Leases) != 0 {
		t.Fatalf("old session retained durable leases on the replacement leader: %+v", after)
	}
	client = p.filesClient(t, ctx, endpoint)
	if current, err := client.Lookup(ctx, 1, p.name); err != nil || current.Inode != p.inode || current.Size != entry.Size || !current.ModTime.Equal(entry.ModTime) || len(current.Chunks) != len(entry.Chunks) {
		t.Fatalf("old-session probes changed the namespace mapping: before=%+v after=%+v err=%v", entry, current, err)
	}
	readMetaRestartFile(t, ctx, client, p.name, p.baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	// A reconnect carrying the same principal but a fresh open is accepted and
	// returns a new handle; the old handle stays invalid. Abort the probe plan
	// so the replacement writer still owns the exact range for assertReplacement.
	freshRPC, fresh := p.openWriter(t, ctx, endpoint)
	fresh.Size = old.End - old.Start
	plan, err := hashicorpWriterCall(ctx, freshRPC, "direct.begin", fresh)
	if err != nil || plan.Direct == nil || plan.Direct.ID == old.ID || plan.Direct.ID == "" {
		t.Fatalf("fresh open after leader change did not begin a new plan: reply=%+v err=%v", plan, err)
	}
	if _, err := hashicorpWriterCall(ctx, freshRPC, "direct.abort", hashicorpWriterRequest{Session: fresh.Session, Handle: fresh.Handle, Lease: plan.Direct.ID}); err != nil {
		t.Fatalf("abort fresh probe plan: %v", err)
	}
	t.Logf("old session rejected by replacement leader: begin=%v commit=%v publish_commit=%v leases=%d; fresh handle began and aborted plan %s", beginErr, commitErr, publishCommitErr, len(after.Leases), plan.Direct.ID)
}
