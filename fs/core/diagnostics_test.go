package core

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"testing"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/metadata"
)

func TestDiagnosticsTrackWritebackAndStoreStages(t *testing.T) {
	ctx := context.Background()
	namespace, err := metadata.OpenNamespace(ctx, metadata.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	gzipCodec, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace:  namespace,
		Chunks:     &chunk.Store{Backend: backend.NewMemory(), Codec: gzipCodec},
		ChunkSize:  1024,
		Workers:    1,
		WriteQueue: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	entry, err := namespace.Create(ctx, 1, "diagnostic.bin", metadata.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle{fs: filesystem, inode: entry.Inode, name: entry.Name}
	if err := handle.writeBuffered(ctx, bytes.Repeat([]byte("a"), 1024), 0); err != nil {
		t.Fatal(err)
	}
	if err := handle.flush(ctx); err != nil {
		t.Fatal(err)
	}
	stats := filesystem.StatsSnapshot()
	if stats.HashAlgorithm != chunk.HashAlgorithm {
		t.Fatalf("hash algorithm missing from diagnostics: %q", stats.HashAlgorithm)
	}
	if stats.QueueSubmittedJobs != 1 || stats.QueueCompletedJobs != 1 || stats.QueuePendingJobs != 0 {
		t.Fatalf("queue stats = %+v", stats)
	}
	if stats.ChunkPutOperations != 1 || stats.EncodeOperations != 1 || stats.BackendPutOperations != 1 {
		t.Fatalf("stage stats = %+v", stats)
	}
	logs := filesystem.Logs(0, 10, false, "diagnostic.bin")
	if len(logs.Entries) != 1 || logs.Entries[0].Operation != "put" {
		t.Fatalf("diagnostic logs = %+v", logs)
	}
}

func TestControlSocketPathIsStableAndShort(t *testing.T) {
	first, err := ControlSocketPath("/mnt/compactfs")
	if err != nil {
		t.Fatal(err)
	}
	second, err := ControlSocketPath("/mnt/./compactfs")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("socket paths differ: %q != %q", first, second)
	}
	if len(first) > 108 {
		t.Fatalf("socket path exceeds Unix limit: %d", len(first))
	}
}

func TestDiagnosticsControlSocketServesStats(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	filesystem := &FileSystem{diag: newDiagnostics()}
	if err := filesystem.startControl("/mnt/compactfs"); err != nil {
		t.Fatal(err)
	}
	defer filesystem.stopControl()
	socket, err := ControlSocketPath("/mnt/compactfs")
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	response, err := client.Get("http://compactfs.local/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("stats status = %d", response.StatusCode)
	}
	var stats Stats
	if err := json.NewDecoder(response.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	if stats.PID == 0 || stats.UpdatedAt.IsZero() {
		t.Fatalf("invalid stats response: %+v", stats)
	}
}
