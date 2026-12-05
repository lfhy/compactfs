package data

import (
	"context"
	"net/http"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestRequestTransferCacheIsBoundToExactHeader(t *testing.T) {
	body := []byte("raw")
	descriptor, err := NewDescriptor(chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		t.Fatal(err)
	}
	first := Transfer{Descriptor: descriptor, NodeID: "node-1", StorageIncarnation: "disk-1", UploadID: "upload-1", AttemptID: "attempt-1"}
	r, err := http.NewRequest(http.MethodPut, "http://data/v1/data/"+descriptor.ObjectID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := SetTransfer(r, first); err != nil {
		t.Fatal(err)
	}
	got, err := RequestTransfer(r)
	if err != nil || got != first {
		t.Fatalf("first transfer=%+v err=%v", got, err)
	}

	second := first
	second.AttemptID = "attempt-2"
	if err := SetTransfer(r, second); err != nil {
		t.Fatal(err)
	}
	got, err = RequestTransfer(r)
	if err != nil || got != second {
		t.Fatalf("changed header reused stale transfer: %+v err=%v", got, err)
	}

	r.Header.Set(TransferHeader, "not-base64")
	if _, err := RequestTransfer(r); err == nil {
		t.Fatal("malformed changed header used cached transfer")
	}
	if err := SetTransfer(r, first); err != nil {
		t.Fatal(err)
	}
	got, err = RequestTransfer(r)
	if err != nil || got != first {
		t.Fatalf("restored header=%+v err=%v", got, err)
	}
}

var benchmarkRequestTransfer Transfer
var benchmarkRequestTransferError error

func benchmarkTransferRequest(b *testing.B) *http.Request {
	body := []byte("raw")
	descriptor, err := NewDescriptor(chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		b.Fatal(err)
	}
	r, err := http.NewRequest(http.MethodPut, "http://data/v1/data/"+descriptor.ObjectID, nil)
	if err != nil {
		b.Fatal(err)
	}
	if err := SetTransfer(r, Transfer{Descriptor: descriptor, NodeID: "node-1", StorageIncarnation: "disk-1", UploadID: "upload-1", AttemptID: "attempt-1"}); err != nil {
		b.Fatal(err)
	}
	return r
}

func BenchmarkRequestTransferParse(b *testing.B) {
	r := benchmarkTransferRequest(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r = r.WithContext(context.Background())
		benchmarkRequestTransfer, benchmarkRequestTransferError = RequestTransfer(r)
	}
}

func BenchmarkRequestTransferCached(b *testing.B) {
	r := benchmarkTransferRequest(b)
	if _, err := RequestTransfer(r); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchmarkRequestTransfer, benchmarkRequestTransferError = RequestTransfer(r)
	}
}
