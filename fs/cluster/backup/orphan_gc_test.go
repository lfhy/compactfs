package backup

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

// collectFixtureOrphan stops the file writer, copies the placement image, and
// runs real signed inventory/delete against the three original Local disks.
// Neither the old core nor the private maintenance index can publish new roots
// during this offline freeze; no live service's ownership is stolen.
func collectFixtureOrphan(t *testing.T, f *backupFixture, live []ObjectRoot) clusterstore.GCReport {
	t.Helper()
	ctx := context.Background()
	if err := f.file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.storage.Close(); err != nil {
		t.Fatal(err)
	}
	keys := map[string]cluster.NodeKeys{}
	for _, m := range f.members {
		keys[m.NodeID] = cluster.NodeKeys{TokenKey: strings.Repeat(m.NodeID+"t", 8), SecretKey: strings.Repeat(m.NodeID+"s", 8), ReceiptKey: strings.Repeat(m.NodeID+"r", 8)}
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "gc", Incarnation: "offline-maintenance", Nodes: keys})
	if err != nil {
		t.Fatal(err)
	}
	var members []clusterstore.Member
	for i, m := range f.members {
		node := m
		server, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: node.NodeID, StorageIncarnation: node.StorageIncarnation, Backend: f.objects[i], StagingDir: t.TempDir(), MaintenancePath: filepath.Join(t.TempDir(), "inventory.db"), ProtectionTTL: time.Nanosecond, MinGCAge: time.Nanosecond,
			Guard: func(_ context.Context, fn func() error) error { return fn() },
			Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
				v, err := authority.VerifyRequest(r, node.NodeID, string(op), clusterdata.TransferObject(tr))
				if err != nil {
					return err
				}
				if v.Claims.Grant.NamespaceID != tr.Descriptor.NamespaceID || v.Claims.Grant.StorageIncarnation != tr.StorageIncarnation {
					return errors.New("scope mismatch")
				}
				return nil
			},
			SignReceipt: func(r clusterdata.Receipt) (string, error) {
				return cluster.SignReceipt(keys[node.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r)), nil
			},
			SignResponse: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer, h http.Header) error {
				_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), node.NodeID)
				if err != nil {
					return err
				}
				h.Set(clusterdata.ResponseSignatureHeader, cluster.SignResponseProof(secret, clusterdata.ResponseProof(r, op, tr, h, 200)))
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close() })
		httpServer := httptest.NewServer(server)
		t.Cleanup(httpServer.Close)
		node.Endpoints = []string{httpServer.URL}
		members = append(members, node)
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{
		Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
			credentials, err := authority.Issue("offline-meta", cluster.Grant{NamespaceID: tr.Descriptor.NamespaceID, TargetNodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "gc", UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(tr)}, Expires: time.Now().Add(time.Minute)})
			if err != nil {
				return err
			}
			return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: clusterdata.TransferObject(tr), RequestID: chunk.Hash([]byte(fmt.Sprint(op, tr.NodeID)))})
		},
		VerifyResponse: func(r *http.Response, op clusterdata.Operation, tr clusterdata.Transfer) error {
			_, secret, err := authority.VerifyCredentials(r.Request.Header.Get(cluster.HeaderAccessKey), r.Request.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
			if err != nil {
				return err
			}
			return clusterdata.VerifyResponse(secret, r, op, tr)
		},
		VerifyReceipt: func(r clusterdata.Receipt) error {
			return cluster.VerifyReceipt(keys[r.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	image := filepath.Join(t.TempDir(), "placement.db")
	file, err := os.Create(image)
	if err != nil {
		t.Fatal(err)
	}
	err = errors.Join(f.index[0].Snapshot(ctx, file), file.Close())
	if err != nil {
		t.Fatal(err)
	}
	index, err := clusterstore.Open(clusterstore.Config{Path: image, Client: client, Nodes: func() []clusterstore.Member { return members }})
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	roots := clusterstore.GCRoots{Generation: "offline-frozen-current-and-backup"}
	for _, root := range live {
		roots.Descriptors = append(roots.Descriptors, root.Record.Descriptor)
	}
	report, err := index.GC(ctx, clusterstore.GCOptions{Grace: time.Nanosecond, MaxObjects: 1000, Freeze: func(_ context.Context, fn func() error) error { return fn() }, Roots: func(context.Context) (clusterstore.GCRoots, error) { return roots, nil }, Validate: func(_ context.Context, generation string) error {
		if generation != roots.Generation {
			return errors.New("generation changed")
		}
		return nil
	}, Check: func(context.Context) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	f.data, f.members = client, members // Keep signed endpoints for restored RF3 rewrite/read tests.
	return report
}
