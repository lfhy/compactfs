package clusterdata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/namespace"
)

func TestDescriptorNamespaceUsesControlIdentityFormat(t *testing.T) {
	for _, id := range []string{"", "ns-A_09", strings.Repeat("a", 128), strings.Repeat("a", 129), "a.b", "a b", "a/b", "a\\b", "a\x00b", "命名空间"} {
		if valid := ValidateNamespaceID(id) == nil; valid != namespace.ValidID(id) {
			t.Fatalf("Data/control namespace validation differs for %q: data=%t", id, valid)
		}
	}
}

func TestScopedDescriptorRetainsLegacyIDAndRejectsVersionConfusion(t *testing.T) {
	payload := []byte("same bytes, different namespace authority")
	legacy, err := NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	// The exact pre-scope schema is the compatibility boundary, including its
	// field order. Adding an empty optional namespace must not rewrite v1 IDs.
	old := struct {
		Version     int    `json:"version"`
		ObjectID    string `json:"object_id"`
		RawHash     string `json:"raw_hash"`
		RawSize     int64  `json:"raw_size"`
		Codec       string `json:"codec"`
		WireVersion int    `json:"wire_version"`
		EncodedHash string `json:"encoded_hash"`
		EncodedSize int64  `json:"encoded_size"`
	}{1, "", chunk.Hash(payload), int64(len(payload)), "raw", 1, chunk.Hash(payload), int64(len(payload))}
	oldJSON, _ := json.Marshal(old)
	if legacy.ObjectID != chunk.Hash(oldJSON) {
		t.Fatal("default namespace changed original v1 content identity")
	}
	a, err := NewScopedDescriptor("ns-a", legacy.RawHash, legacy.RawSize, "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewScopedDescriptor("ns-b", legacy.RawHash, legacy.RawSize, "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	if a.Version != ScopedVersion || a.ObjectID == b.ObjectID || a.ObjectID == legacy.ObjectID {
		t.Fatal("scoped objects deduplicate across namespace")
	}
	for _, d := range []Descriptor{
		func() Descriptor { d := a; d.NamespaceID = "ns-b"; return d }(),
		func() Descriptor { d := a; d.Version = Version; d.ObjectID = d.ID(); return d }(),
		func() Descriptor { d := legacy; d.Version = ScopedVersion; d.ObjectID = d.ID(); return d }(),
		func() Descriptor { d := a; d.NamespaceID = "../escape"; d.ObjectID = d.ID(); return d }(),
	} {
		if err := d.Validate(0); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid scoped descriptor accepted: %+v %v", d, err)
		}
	}
}

func TestScopedDataReceiptAndPersistentRepresentationBindNamespace(t *testing.T) {
	payload := bytes.Repeat([]byte("scoped immutable representation"), 1024)
	tr, objects, server, _ := fixture(t, payload)
	server.cfg.SignReceipt = func(receipt Receipt) (string, error) {
		return cluster.SignReceipt("receipt-key-at-least-thirty-two-bytes", ReceiptBytes(receipt)), nil
	}
	h := httptest.NewServer(server)
	defer h.Close()
	c, err := NewClient(ClientConfig{VerifyReceipt: func(receipt Receipt) error {
		return cluster.VerifyReceipt("receipt-key-at-least-thirty-two-bytes", ReceiptBytes(receipt), receipt.Signature)
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	node := Node{NodeID: tr.NodeID, Endpoints: []string{h.URL}}
	var receipts []Receipt
	for _, namespace := range []string{"ns-a", "ns-b"} {
		d, err := NewScopedDescriptor(namespace, chunk.Hash(payload), int64(len(payload)), "raw", payload)
		if err != nil {
			t.Fatal(err)
		}
		transfer := tr
		transfer.Descriptor = d
		receipt, err := c.Put(context.Background(), node, transfer, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, receipt)
		got, err := c.Get(context.Background(), node, transfer)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("scoped data read: %v", err)
		}
	}
	if receipts[0].Descriptor.ObjectID == receipts[1].Descriptor.ObjectID {
		t.Fatal("Data scope identity collision")
	}
	mutated := receipts[0]
	mutated.Descriptor = receipts[1].Descriptor
	if cluster.VerifyReceipt("receipt-key-at-least-thirty-two-bytes", ReceiptBytes(mutated), mutated.Signature) == nil {
		t.Fatal("receipt signature accepted substituted namespace")
	}
	stored, err := objects.List(context.Background(), "clusterdata/v1/objects/")
	if err != nil || len(stored) != 2 {
		t.Fatalf("scoped physical objects=%d err=%v", len(stored), err)
	}
	// Namespace substitution with an old object ID is rejected before storage.
	bad := tr
	bad.Descriptor = receipts[0].Descriptor
	bad.Descriptor.NamespaceID = "ns-b"
	r := httptest.NewRequest(http.MethodGet, "/v1/data/"+bad.Descriptor.ObjectID, nil)
	_ = SetTransfer(r, bad)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	if w.Code == http.StatusOK {
		t.Fatal("Data served cross-namespace descriptor substitution")
	}
	if _, err := objects.Stat(context.Background(), ObjectKey(receipts[0].Descriptor)); errors.Is(err, backend.ErrNotFound) {
		t.Fatal("original scoped object disappeared")
	}
}
