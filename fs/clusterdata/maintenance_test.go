package clusterdata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

type guardedDeleteBackend struct {
	*backend.Local
	guarded *atomic.Bool
}

func (b guardedDeleteBackend) Delete(ctx context.Context, key string) error {
	if !b.guarded.Load() {
		return errors.New("physical unlink escaped generation guard")
	}
	return b.Local.Delete(ctx, key)
}

func TestAuthenticatedInventoryStatDeleteAndUploadProtection(t *testing.T) {
	ctx := context.Background()
	keys := cluster.NodeKeys{TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}
	newAuthority := func(epoch uint64) *cluster.Authority {
		t.Helper()
		a, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "maintenance", Incarnation: "meta", AuthEpoch: epoch, Nodes: map[string]cluster.NodeKeys{"data": keys}})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	old := newAuthority(1)
	var active atomic.Pointer[cluster.Authority]
	active.Store(old)
	var fenced atomic.Bool
	var guarded atomic.Bool
	objects, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	server, err := NewServer(ServerConfig{NodeID: "data", StorageIncarnation: "disk", Backend: guardedDeleteBackend{objects, &guarded}, StagingDir: staging, MaintenancePath: filepath.Join(t.TempDir(), "inventory.db"), ProtectionTTL: 100 * time.Millisecond, MinGCAge: time.Nanosecond,
		Guard: func(_ context.Context, fn func() error) error {
			guarded.Store(true)
			defer guarded.Store(false)
			return fn()
		},
		Gate: func(context.Context) error {
			if fenced.Load() {
				return errors.New("fenced")
			}
			return nil
		},
		Authorize: func(r *http.Request, op Operation, tr Transfer) error {
			v, err := active.Load().VerifyRequest(r, tr.NodeID, string(op), TransferObject(tr))
			if err != nil {
				return err
			}
			if g := v.Claims.Grant; g.NamespaceID != tr.Descriptor.NamespaceID || g.StorageIncarnation != tr.StorageIncarnation || g.UploadID != tr.UploadID || g.AttemptID != tr.AttemptID {
				return errors.New("transfer scope")
			}
			return nil
		},
		SignReceipt: func(r Receipt) (string, error) { return cluster.SignReceipt(keys.ReceiptKey, ReceiptBytes(r)), nil },
		SignResponse: func(r *http.Request, op Operation, tr Transfer, header http.Header) error {
			_, secret, err := active.Load().VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
			if err != nil {
				return err
			}
			header.Set(ResponseSignatureHeader, cluster.SignResponseProof(secret, ResponseProof(r, op, tr, header, 200)))
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	h := httptest.NewServer(server)
	t.Cleanup(h.Close)
	client, err := NewClient(ClientConfig{
		Authorize: func(r *http.Request, op Operation, tr Transfer) error {
			creds, err := old.Issue("meta", cluster.Grant{NamespaceID: tr.Descriptor.NamespaceID, TargetNodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "maintenance", UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{TransferObject(tr)}, Expires: time.Now().Add(time.Minute)})
			if err != nil {
				return err
			}
			return cluster.SignRequest(r, creds, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: TransferObject(tr), RequestID: "request"})
		},
		VerifyResponse: func(resp *http.Response, op Operation, tr Transfer) error {
			_, secret, err := old.VerifyCredentials(resp.Request.Header.Get(cluster.HeaderAccessKey), resp.Request.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
			if err != nil {
				return err
			}
			return VerifyResponse(secret, resp, op, tr)
		},
		VerifyReceipt: func(r Receipt) error { return cluster.VerifyReceipt(keys.ReceiptKey, ReceiptBytes(r), r.Signature) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	node := Node{NodeID: "data", Endpoints: []string{h.URL}}
	var transfers []Transfer
	for i := 0; i < 3; i++ {
		payload := bytes.Repeat([]byte(fmt.Sprint("payload", i)), 128)
		d, err := NewScopedDescriptor("scope-a", chunk.Hash(payload), int64(len(payload)), "raw", payload)
		if err != nil {
			t.Fatal(err)
		}
		tr := Transfer{Descriptor: d, NodeID: "data", StorageIncarnation: "disk", UploadID: fmt.Sprint("upload", i), AttemptID: "attempt"}
		if _, err := client.Put(ctx, node, tr, bytes.NewReader(payload)); err != nil {
			t.Fatal(err)
		}
		tr.UploadID, tr.AttemptID = "", ""
		transfers = append(transfers, tr)
	}
	time.Sleep(120 * time.Millisecond)
	before := time.Now().UTC().Add(-time.Millisecond)
	request := InventoryRequest{Epoch: "mark-a", Before: before, Limit: 1}
	seen := map[string]bool{}
	for {
		page, err := client.InventoryAt(ctx, node, "disk", request)
		if err != nil || len(page.Objects) != 1 {
			t.Fatalf("inventory=%+v err=%v", page, err)
		}
		seen[page.Objects[0].Descriptor.ObjectID] = true
		if page.Next == "" {
			break
		}
		request.Cursor = page.Next
	}
	if len(seen) != 3 {
		t.Fatal("paged inventory omitted objects")
	}
	if _, err := client.InventoryAt(ctx, node, "new-disk", InventoryRequest{Epoch: "wrong", Before: before, Limit: 1}); err == nil {
		t.Fatal("new disk impersonated old incarnation")
	}
	if info, err := client.StatObject(ctx, node, transfers[0]); err != nil || info.Descriptor != transfers[0].Descriptor {
		t.Fatalf("stat=%+v err=%v", info, err)
	}
	condition := DeleteCondition{Epoch: "mark-a", Before: before}
	if err := client.DeleteObject(ctx, node, transfers[0], DeleteCondition{Epoch: "wrong", Before: before}); !errors.Is(err, ErrProtected) {
		t.Fatalf("unknown mark accepted: %v", err)
	}
	if _, err := client.InventoryAt(ctx, node, "disk", InventoryRequest{Epoch: "mark-b", Before: before, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteObject(ctx, node, transfers[0], condition); !errors.Is(err, ErrProtected) {
		t.Fatalf("superseded mark accepted: %v", err)
	}
	condition.Epoch = "mark-b"
	fenced.Store(true)
	if err := client.DeleteObject(ctx, node, transfers[0], condition); err == nil {
		t.Fatal("fenced delete accepted")
	}
	fenced.Store(false)
	if err := client.DeleteObject(ctx, node, transfers[0], condition); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Stat(ctx, ObjectKey(transfers[0].Descriptor)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("deleted entity remains: %v", err)
	}

	// Start an upload of an existing old object and stop its body while the
	// server owns the object lock. Sweep must wait, then observe its new lease.
	tr := transfers[1]
	payload := bytes.Repeat([]byte("payload1"), 128)
	tr.UploadID, tr.AttemptID = "renew-upload", "renew-attempt"
	reader, writer := io.Pipe()
	uploadDone := make(chan error, 1)
	go func() { _, err := client.Put(ctx, node, tr, reader); uploadDone <- err }()
	t.Cleanup(func() { _ = writer.Close(); _ = reader.Close() })
	if _, err := writer.Write(payload[:1]); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		entries, _ := os.ReadDir(staging)
		if len(entries) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("upload never acquired staging/object ownership")
		}
		time.Sleep(time.Millisecond)
	}
	deleteDone := make(chan error, 1)
	go func() { deleteDone <- client.DeleteObject(ctx, node, transfers[1], condition) }()
	if _, err := writer.Write(payload[1:]); err != nil {
		t.Fatal(err)
	}
	_ = writer.Close()
	if err := <-uploadDone; err != nil {
		t.Fatal(err)
	}
	if err := <-deleteDone; !errors.Is(err, ErrProtected) {
		t.Fatalf("sweep deleted in-flight upload: %v", err)
	}
	if got, err := client.Get(ctx, node, transfers[1]); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("protected read=%d err=%v", len(got), err)
	}
	active.Store(newAuthority(2))
	if err := client.DeleteObject(ctx, node, transfers[2], condition); err == nil {
		t.Fatal("old gate token deleted an entity after authority advancement")
	}
}

func TestInventoryBackfillsLegacyAndDescriptorOnlyIntentsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	objects, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		payload := []byte(fmt.Sprint("legacy payload ", i))
		d, err := NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := json.Marshal(d)
		if err := objects.PutImmutable(ctx, descriptorKey(d.ObjectID), bytes.NewReader(body), int64(len(body))); err != nil {
			t.Fatal(err)
		}
		if i != 2 {
			if err := objects.PutImmutable(ctx, ObjectKey(d), bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatal(err)
			}
		}
	}
	cfg := ServerConfig{NodeID: "data", StorageIncarnation: "disk", Backend: objects, StagingDir: t.TempDir(), MaintenancePath: filepath.Join(t.TempDir(), "inventory.db"), Guard: func(_ context.Context, fn func() error) error { return fn() }, Authorize: func(*http.Request, Operation, Transfer) error { return nil }, SignResponse: func(*http.Request, Operation, Transfer, http.Header) error { return nil }}
	server, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	request := InventoryRequest{Epoch: "first", Before: time.Now().UTC().Add(-time.Hour), Limit: 10}
	page, err := server.inventoryPage(ctx, request)
	if err != nil || len(page.Objects) != 3 {
		t.Fatalf("backfill=%+v err=%v", page, err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	server, err = NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	page2, err := server.inventoryPage(ctx, request)
	if err != nil || len(page2.Objects) != 3 {
		t.Fatalf("restart inventory=%+v err=%v", page2, err)
	}
	for i := range page.Objects {
		if page.Objects[i] != page2.Objects[i] {
			t.Fatal("restart renewed or changed durable catalog lease")
		}
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.StorageIncarnation = "replacement-disk"
	if invalid, err := NewServer(cfg); err == nil {
		_ = invalid.Close()
		t.Fatal("inventory accepted another disk incarnation")
	}
}
