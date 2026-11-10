package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"syscall"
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

type namespaceFixture struct {
	url       string
	authority *cluster.Authority
	root      *Server
}

// Every namespace shares the actual RF3 placement database and Data services,
// while its core owns an independent metadata volume. The Data authorization
// hook enforces the namespace binding in addition to the signed object scope.
func newNamespaceFixture(t *testing.T) *namespaceFixture {
	t.Helper()
	keys := map[string]cluster.NodeKeys{}
	for i, id := range []string{"meta", "d0", "d1", "d2"} {
		keys[id] = cluster.NodeKeys{TokenKey: strings.Repeat(fmt.Sprint(i)+"t", 32), SecretKey: strings.Repeat(fmt.Sprint(i)+"s", 32), ReceiptKey: strings.Repeat(fmt.Sprint(i)+"r", 32)}
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "namespaces", Incarnation: "epoch1", Nodes: keys})
	if err != nil {
		t.Fatal(err)
	}
	var members []clusterstore.Member
	for _, id := range []string{"d0", "d1", "d2"} {
		k := keys[id]
		data, err := clusterdata.NewServer(clusterdata.ServerConfig{
			NodeID: id, StorageIncarnation: "disk", Backend: backend.NewMemory(), StagingDir: t.TempDir(),
			Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
				v, err := authority.VerifyRequest(r, id, string(op), clusterdata.TransferObject(tr))
				if err != nil {
					return err
				}
				if v.Claims.Grant.NamespaceID != tr.Descriptor.NamespaceID {
					return cluster.Error(cluster.CodePermissionDenied, "descriptor namespace mismatch")
				}
				return nil
			},
			SignReceipt: func(r clusterdata.Receipt) (string, error) {
				return cluster.SignReceipt(k.ReceiptKey, clusterdata.ReceiptBytes(r)), nil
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
			t.Fatal(err)
		}
		h := httptest.NewServer(data)
		t.Cleanup(h.Close)
		members = append(members, clusterstore.Member{NodeID: id, StorageIncarnation: "disk", Endpoints: []string{h.URL}, Healthy: true})
	}
	dataClient, err := clusterdata.NewClient(clusterdata.ClientConfig{
		Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
			cr, err := authority.Issue("meta", cluster.Grant{NamespaceID: tr.Descriptor.NamespaceID, TargetNodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "meta", UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(tr)}, Expires: time.Now().Add(time.Minute)})
			if err != nil {
				return err
			}
			return cluster.SignRequest(r, cr, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: clusterdata.TransferObject(tr), RequestID: "meta-transfer"})
		},
		VerifyReceipt: func(r clusterdata.Receipt) error {
			return cluster.VerifyReceipt(keys[r.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dataClient.Close)
	store, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(t.TempDir(), "index.db"), Nodes: func() []clusterstore.Member { return members }, Client: dataClient})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	identities := map[string]cluster.Identity{
		"root": {Principal: "root", SecretAccessKey: integrationSecret, Roles: []string{"client"}},
		"a1":   {Principal: "shared-principal", NamespaceID: "scope-a", SecretAccessKey: integrationSecret, Roles: []string{"client"}},
		"a2":   {Principal: "another-a", NamespaceID: "scope-a", SecretAccessKey: integrationSecret, Roles: []string{"client"}},
		"b":    {Principal: "shared-principal", NamespaceID: "scope-b", SecretAccessKey: integrationSecret, Roles: []string{"client"}},
		"ar":   {Principal: "reader-a", NamespaceID: "scope-a", SecretAccessKey: integrationSecret, Roles: []string{"reader"}},
		"lost": {Principal: "unavailable", NamespaceID: "scope-missing", SecretAccessKey: integrationSecret, Roles: []string{"client"}},
	}
	newServer := func(namespace string, children map[string]*Server) *Server {
		t.Helper()
		scoped, err := store.Scope(namespace)
		if err != nil {
			t.Fatal(err)
		}
		encoder, err := chunk.CPUCodec("raw")
		if err != nil {
			t.Fatal(err)
		}
		fs, err := core.New(core.Config{Metadata: &meta.Options{Path: filepath.Join(t.TempDir(), "meta.db"), Engine: meta.EngineBolt}, Chunks: &chunk.Store{Backend: scoped, Codec: encoder}, ChunkSize: 64 << 10, Read: &core.ReadConfig{Workers: 1}, Workers: 1, WriteQueue: 4})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = fs.Close() })
		s, err := NewServer(ServerConfig{NamespaceID: namespace, Namespaces: children, FileSystem: fs, Store: scoped, DataKeys: keys, Encoder: "raw", Authority: authority, ClusterID: "namespaces", NodeID: "meta", Keys: identities})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close(context.Background()) })
		return s
	}
	a, b := newServer("scope-a", nil), newServer("scope-b", nil)
	root := newServer("", map[string]*Server{"scope-a": a, "scope-b": b})
	h := httptest.NewServer(root)
	t.Cleanup(h.Close)
	return &namespaceFixture{url: h.URL, authority: authority, root: root}
}

func (f *namespaceFixture) dial(t *testing.T, key, namespace string) *Client {
	t.Helper()
	c, err := Dial(context.Background(), ClientConfig{Server: f.url, ClusterID: "namespaces", NodeID: "meta", AccessKeyID: key, SecretAccessKey: integrationSecret, NamespaceID: namespace})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestNamespacesShareHTTPServicesWithoutSharingAuthority(t *testing.T) {
	f := newNamespaceFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root, a1, a2, b := f.dial(t, "root", ""), f.dial(t, "a1", "scope-a"), f.dial(t, "a2", "scope-a"), f.dial(t, "b", "scope-b")
	if root.VolumeID() == a1.VolumeID() || root.VolumeID() == b.VolumeID() || a1.VolumeID() == b.VolumeID() || a1.VolumeID() != a2.VolumeID() {
		t.Fatalf("unexpected volume identities: root=%s a1=%s a2=%s b=%s", root.VolumeID(), a1.VolumeID(), a2.VolumeID(), b.VolumeID())
	}
	create := func(c *Client, name string, content []byte) *File {
		t.Helper()
		file, err := c.CreateData(ctx, 1, name, 0)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := file.WriteAt(ctx, content, 0); err != nil || n != len(content) {
			t.Fatalf("write %s: n=%d err=%v", name, n, err)
		}
		if err := file.Sync(ctx, true); err != nil {
			t.Fatal(err)
		}
		return file.(*File)
	}
	read := func(file core.DataFile, want []byte) {
		t.Helper()
		got := make([]byte, len(want))
		if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
			t.Fatalf("read inode %d: n=%d err=%v got=%q want=%q", file.Inode(), n, err, got, want)
		}
	}
	wantA, wantB := []byte("namespace A private content"), []byte("namespace B different longer content!!")
	aFile, bFile := create(a1, "same-name", wantA), create(b, "same-name", wantB)
	if aFile.Inode() != bFile.Inode() {
		t.Fatalf("test needs colliding inode numbers, got %d and %d", aFile.Inode(), bFile.Inode())
	}
	entry, err := a2.Lookup(ctx, 1, "same-name")
	if err != nil || entry.Inode != aFile.Inode() {
		t.Fatalf("second A identity cannot see shared file: entry=%+v err=%v", entry, err)
	}
	aPeer, err := a2.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	read(aPeer, wantA)
	read(bFile, wantB)
	// Raw inode requests resolve against the authenticated identity, including
	// when the principal string happens to be equal in A and B.
	if e, err := b.GetAttr(ctx, aFile.Inode()); err != nil || e.Size != int64(len(wantB)) {
		t.Fatalf("raw inode did not resolve B: entry=%+v err=%v", e, err)
	}
	for _, name := range []string{"same-name", "only-a"} {
		if name == "only-a" {
			create(a1, name, []byte("never in B or root"))
		}
		if _, err := root.Lookup(ctx, 1, name); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("default namespace observed %q: %v", name, err)
		}
	}
	onlyA, err := a1.Lookup(ctx, 1, "only-a")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []*Client{root, b} {
		if _, err := c.GetAttr(ctx, onlyA.Inode); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("foreign inode became reachable in %q: %v", c.info.NamespaceID, err)
		}
	}
	wantRoot := []byte("default volume private content")
	rootFile := create(root, "same-name", wantRoot)
	if rootFile.Inode() != aFile.Inode() {
		t.Fatal("default namespace did not exercise colliding inode numbers")
	}
	read(rootFile, wantRoot)

	t.Run("handles and sessions", func(t *testing.T) {
		for _, c := range []*Client{root, b, a2} {
			if _, err := c.call(ctx, "file.stat", request{Handle: aFile.id}); !errors.Is(err, syscall.EBADF) {
				t.Fatalf("foreign handle accepted in %q: %v", c.info.NamespaceID, err)
			}
		}
		if _, err := call(ctx, a2.rpc, "file.stat", request{Session: a1.session, Handle: aFile.id}); !errors.Is(err, syscall.EACCES) {
			t.Fatalf("another A principal reused A1 session: %v", err)
		}
		if _, err := call(ctx, b.rpc, "file.stat", request{Session: a1.session, Handle: aFile.id}); !errors.Is(err, syscall.EBADF) {
			t.Fatalf("equal principal crossed namespace using stolen session: %v", err)
		}
		var raw reply
		if err := b.rpc.Call(ctx, "lookup", map[string]any{"session": b.session, "parent": 1, "name": "only-a", "namespace_id": "scope-a"}, &raw); err != nil || !errors.Is(raw.err(), syscall.ENOENT) {
			t.Fatalf("untrusted request namespace selected A: reply=%+v err=%v", raw, err)
		}
	})

	t.Run("reader and mount identity", func(t *testing.T) {
		reader := f.dial(t, "ar", "scope-a")
		file, err := reader.OpenData(ctx, aFile.Inode())
		if err != nil {
			t.Fatal(err)
		}
		read(file, wantA)
		_, err = reader.CreateData(ctx, 1, "forbidden", 0)
		requirePermissionDenied(t, err)
		_, err = file.WriteAt(ctx, []byte("bad"), 0)
		requirePermissionDenied(t, err)
		requirePermissionDenied(t, file.Truncate(ctx, 1))
		for _, tc := range []struct{ key, namespace, secret string }{
			{"a1", "scope-b", integrationSecret},
			{"a1", "", integrationSecret},
			{"a1", "scope-a", strings.Repeat("wrong", 10)},
			{"lost", "scope-missing", integrationSecret},
		} {
			c, err := Dial(ctx, ClientConfig{Server: f.url, ClusterID: "namespaces", NodeID: "meta", AccessKeyID: tc.key, NamespaceID: tc.namespace, SecretAccessKey: tc.secret})
			if c != nil {
				_ = c.Close()
			}
			if err == nil {
				t.Fatalf("incorrect mount identity accepted: key=%s namespace=%q", tc.key, tc.namespace)
			}
		}
	})

	t.Run("HTTP file plan namespace", func(t *testing.T) {
		aPlan, err := aFile.call(ctx, "read.plan", request{Size: int64(len(wantA))})
		if err != nil || aPlan.Plan == nil {
			t.Fatalf("A read plan: %v", err)
		}
		bPlan, err := bFile.call(ctx, "read.plan", request{Size: int64(len(wantB))})
		if err != nil || bPlan.Plan == nil {
			t.Fatalf("B read plan: %v", err)
		}
		mixed := *aPlan.Plan
		mixed.Credentials = bPlan.Plan.Credentials
		if data, err := b.transfer(ctx, mixed, nil); err == nil || len(data) != 0 {
			t.Fatalf("B credentials read A HTTP plan: bytes=%d err=%v", len(data), err)
		}
		if data, err := a1.transfer(ctx, *aPlan.Plan, nil); err != nil || !bytes.Equal(data, wantA) {
			t.Fatalf("denied substitution consumed legitimate A plan: %v", err)
		}
		if data, err := b.transfer(ctx, *bPlan.Plan, nil); err != nil || !bytes.Equal(data, wantB) {
			t.Fatalf("legitimate B HTTP stream: %v", err)
		}
	})

	t.Run("RF3 descriptors and STS", func(t *testing.T) {
		getGrant := func(file *File) dataGrant {
			t.Helper()
			r, err := file.call(ctx, "direct.read", request{Size: 1})
			if err != nil || r.Direct == nil || len(r.Direct.Leaves) != 1 {
				t.Fatalf("direct read plan: %+v err=%v", r, err)
			}
			for _, grants := range r.Direct.Leaves {
				if len(grants) != clusterstore.Replicas {
					t.Fatalf("got %d replicas, want RF3", len(grants))
				}
				return grants[0]
			}
			panic("missing leaves")
		}
		ag, bg := getGrant(aFile), getGrant(bFile)
		for namespace, g := range map[string]dataGrant{"scope-a": ag, "scope-b": bg} {
			claims, _, err := f.authority.VerifyCredentials(g.Credentials.AccessKeyID, g.Credentials.SecurityToken, g.Node.NodeID)
			if err != nil || claims.Grant.NamespaceID != namespace || g.Transfer.Descriptor.NamespaceID != namespace || g.Transfer.Descriptor.Version != clusterdata.ScopedVersion {
				t.Fatalf("unscoped descriptor or STS: namespace=%s grant=%+v err=%v", namespace, g, err)
			}
		}
		// Make B's representation address the same Data node as A's grant.
		foreign := bg.Transfer
		foreign.NodeID, foreign.StorageIncarnation = ag.Transfer.NodeID, ag.Transfer.StorageIncarnation
		requestData := func(tr clusterdata.Transfer, credentials cluster.Credentials) int {
			t.Helper()
			r, err := http.NewRequestWithContext(ctx, http.MethodGet, ag.Node.Endpoints[0]+"/v1/data/"+tr.Descriptor.ObjectID, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := clusterdata.SetTransfer(r, tr); err != nil {
				t.Fatal(err)
			}
			if err := cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(clusterdata.Read), Object: clusterdata.TransferObject(tr), RequestID: "namespace-boundary"}); err != nil {
				t.Fatal(err)
			}
			resp, err := a1.http.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			return resp.StatusCode
		}
		if status := requestData(foreign, ag.Credentials); status != http.StatusForbidden {
			t.Fatalf("A STS accessed B descriptor: HTTP %d", status)
		}
		// Even a correctly signed object grant is rejected when its namespace
		// claim disagrees with the descriptor, independently of object equality.
		mixed, err := f.authority.Issue("a1", cluster.Grant{NamespaceID: "scope-a", TargetNodeID: foreign.NodeID, StorageIncarnation: foreign.StorageIncarnation, Operation: string(clusterdata.Read), VolumeID: a1.VolumeID(), PlanID: "mixed-scope", Objects: []cluster.ObjectScope{clusterdata.TransferObject(foreign)}, Expires: time.Now().Add(time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		if status := requestData(foreign, mixed); status != http.StatusForbidden {
			t.Fatalf("Data accepted namespace/descriptor disagreement: HTTP %d", status)
		}
		begin, err := aFile.call(ctx, "direct.begin", request{Size: int64(len(wantA))})
		if err != nil || begin.Direct == nil {
			t.Fatalf("begin A write: %v", err)
		}
		defer func() { _, _ = aFile.call(ctx, "direct.abort", request{Lease: begin.Direct.ID}) }()
		d := bg.Transfer.Descriptor
		ref := wireRef{Ref: chunk.Ref{Hash: d.RawHash, RawSize: d.RawSize, StoredSize: d.EncodedSize, Codec: d.Codec}}
		if _, err := aFile.call(ctx, "direct.prepare", request{Lease: begin.Direct.ID, Descriptor: &d, Reference: ref}); err == nil {
			t.Fatal("A write lease prepared a B namespace descriptor")
		}
		read(aPeer, wantA)
		read(bFile, wantB)
		read(rootFile, wantRoot)
	})
}
