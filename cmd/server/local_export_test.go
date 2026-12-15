package server

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

type localExportRequestCounter struct {
	base  http.RoundTripper
	files atomic.Int64
	fast  atomic.Int64
}

func (c *localExportRequestCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path != "/v1/files/write" && len(r.URL.Path) >= len("/v1/files/") && r.URL.Path[:len("/v1/files/")] == "/v1/files/" {
		c.files.Add(1)
	}
	if r.URL.Path == "/v1/files/write" {
		c.fast.Add(1)
	}
	return c.base.RoundTrip(r)
}

func TestLocalExportSharesOneNamespaceAndCapacity(t *testing.T) {
	roles := initializedCluster(t)
	metaPath := filepath.Join(roles, "meta.json")
	clientConfig, err := cluster.LoadConfig(filepath.Join(roles, "client.json"))
	if err != nil {
		t.Fatal(err)
	}

	state := t.TempDir()
	backend := filepath.Join(state, "backend")
	metadata := filepath.Join(state, "metadata.db")
	config := filepath.Join(state, "storage.toml")
	if err := os.WriteFile(config, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()

	command := &Command{}
	if err := command.Init("meta", "-c", config,
		"--cluster-config", metaPath, "--listen", address,
		"--backend", backend, "--metadata", metadata, "--cache", "",
		"--writeback=false", "--metadata-backup=false", "--codec", "raw",
		"--chunk-size", "64KiB", "--worker-mode", "local", "--local-export",
		"--external-auth=false"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	identity, err := cluster.LoadConfig(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.runLocalExport(ctx, identity) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("local export stop: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("local export did not stop")
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		response, getErr := http.Get("http://" + address + "/healthz")
		if getErr == nil {
			status := response.StatusCode
			_ = response.Body.Close()
			if status == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("local export health unavailable: %v", getErr)
		}
		time.Sleep(time.Millisecond)
	}

	counter := &localExportRequestCounter{base: http.DefaultTransport}
	client, err := clusterfs.Dial(context.Background(), clusterfs.ClientConfig{
		Server:          "http://" + address,
		ClusterID:       clientConfig.ClusterID,
		AccessKeyID:     clientConfig.AccessKeyID,
		SecretAccessKey: clientConfig.SecretAccessKey,
		HTTPClient:      &http.Client{Transport: counter},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	stats, err := client.StatFS(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalBytes == 0 || stats.BlockSize == 0 {
		t.Fatalf("invalid exported capacity: %+v", stats)
	}

	body := bytes.Repeat([]byte("hello cpfs across the local chunk window\n"), (128<<10)/41)
	file, err := client.CreateData(context.Background(), 1, "shared", int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	filesBefore := counter.files.Load()
	if _, err := file.WriteAt(context.Background(), body, 0); err != nil {
		t.Fatal(err)
	}
	if got := counter.files.Load() - filesBefore; got != 0 {
		t.Fatalf("local-export write used %d legacy body transfers, want zero", got)
	}
	if got := counter.fast.Load(); got != 1 {
		t.Fatalf("local-export write did not use one fast body request: %d", got)
	}
	if err := file.Sync(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	readback := make([]byte, len(body))
	if _, err := file.ReadAt(context.Background(), readback, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if string(readback) != string(body) {
		t.Fatalf("readback=%q want=%q", readback, body)
	}
	if err := file.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}
