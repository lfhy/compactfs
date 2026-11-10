package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
)

func TestSPDKConfigurationScopesOverridesAndMaintenance(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	config := filepath.Join(root, "config.toml")
	text := `[storage]
backend_type = 'spdk'
backend = 's3://old-location/ignored'
[storage.spdk]
socket = '~/files.sock'
max_conns = 64
expected_identity = 'files-store'
[block.storage]
backend_type = 'spdk'
[block.storage.spdk]
socket = '~/blocks.sock'
max_conns = 16
expected_identity = 'block-store'
`
	if err := os.WriteFile(config, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("-c", config, "--spdk-max-conns", "128", "/mnt/test"); err != nil {
		t.Fatal(err)
	}
	files := mount.opts
	if files.Kind != "spdk" || files.SPDK.Socket != filepath.Join(root, "files.sock") || files.SPDK.MaxConns != 128 || files.SPDK.ExpectedIdentity != "files-store" {
		t.Fatalf("SPDK mount configuration: %+v", files.BackendConfig)
	}
	if files.Description() != "spdk:"+files.SPDK.Socket {
		t.Fatalf("description=%s", files.Description())
	}
	block := &blkCommand{}
	if err := block.Init("-c", config); err != nil {
		t.Fatal(err)
	}
	if block.storage.Kind != "spdk" || block.storage.SPDK.Socket != filepath.Join(root, "blocks.sock") || block.storage.SPDK.MaxConns != 16 || block.storage.SPDK.ExpectedIdentity != "block-store" {
		t.Fatalf("SPDK block configuration: %+v", block.storage.BackendConfig)
	}
	for _, view := range []*Profile{files.ForMaintenance(MaintenancePolicy{}), files.ForNewVolume(), files.ForNamespace(NamespaceConfig{ID: "team-a"})} {
		if view.Kind != "spdk" || view.SPDK != files.SPDK {
			t.Fatalf("derived profile lost SPDK configuration: %+v", view.BackendConfig)
		}
	}
	// Init and maintenance selection have no listener to connect to.
	if _, err := os.Stat(files.SPDK.Socket); !os.IsNotExist(err) {
		t.Fatalf("configuration opened or created a socket: %v", err)
	}
}

func TestSPDKConfigurationRejectsInvalidSelectionWithoutFallback(t *testing.T) {
	for name, config := range map[string]backend.SPDKConfig{
		"missing socket":  {},
		"relative socket": {Socket: "relative.sock"},
		"negative pool":   {Socket: "/tmp/cpfs.sock", MaxConns: -1},
		"oversized pool":  {Socket: "/tmp/cpfs.sock", MaxConns: 1025},
	} {
		t.Run(name, func(t *testing.T) {
			options := BackendConfig{Kind: "spdk", Root: "s3://old-location/ignored", SPDK: config}
			if err := options.Validate(); err == nil {
				t.Fatal("accepted invalid SPDK configuration")
			}
			if options.Kind != "spdk" {
				t.Fatalf("fell back to %q", options.Kind)
			}
		})
	}
	root := t.TempDir()
	options := BackendConfig{Kind: "spdk", Root: filepath.Join(root, "local-must-not-exist"), SPDK: backend.SPDKConfig{Socket: filepath.Join(root, "missing.sock")}}
	if objects, err := options.Open(context.Background()); err == nil {
		_ = objects.(interface{ Close() error }).Close()
		t.Fatal("opened an unavailable SPDK service")
	}
	if _, err := os.Lstat(options.Root); !os.IsNotExist(err) {
		t.Fatalf("SPDK failure created a local backend: %v", err)
	}
}

type borrowedBackend struct {
	backend.Backend
	closes atomic.Int32
}

func (b *borrowedBackend) Close() error { b.closes.Add(1); return nil }

func TestRuntimeDoesNotCloseBorrowedBackend(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint("late-error=", fail), func(t *testing.T) {
			root := t.TempDir()
			mount := &mountCommand{}
			if err := mount.Init("-c", emptyConfig(t), "--metadata", filepath.Join(root, "meta.db"), "--cache", "", "--codec", "none", "--worker-mode", "local", "--metadata-backup=false", "/mnt/test"); err != nil {
				t.Fatal(err)
			}
			objects := &borrowedBackend{Backend: backend.NewMemory()}
			mount.opts.injectBackend = objects
			if fail {
				mount.opts.cacheRoot = filepath.Join(root, "cache")
				mount.opts.cacheBytesText = "invalid"
			}
			runtime, err := Open(mount.opts)
			if fail && err == nil || !fail && err != nil {
				t.Fatalf("Open: %v", err)
			}
			if runtime != nil {
				if err := runtime.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if objects.closes.Load() != 0 {
				t.Fatal("runtime closed a borrowed backend")
			}
			_ = objects.Close()
		})
	}
}

// This fixture only performs the production client's HELLO. It observes actual
// socket ownership; no object operation or backend commit is simulated.
func TestRuntimeClosesOwnedSPDKConnection(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint("late-error=", fail), func(t *testing.T) {
			socketRoot, err := os.MkdirTemp("", "cpfs-spdk-owner-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(socketRoot)
			socket := filepath.Join(socketRoot, "objects.sock")
			listener, err := net.Listen("unix", socket)
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			disconnected := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					disconnected <- err
					return
				}
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				var header [32]byte
				if _, err := io.ReadFull(conn, header[:]); err != nil {
					disconnected <- err
					return
				}
				if binary.BigEndian.Uint32(header[:4]) != 0x43535031 || binary.BigEndian.Uint16(header[4:6]) != 1 {
					disconnected <- errors.New("expected HELLO")
					return
				}
				identity := []byte("owned-cli-test-store")
				binary.BigEndian.PutUint64(header[16:24], uint64(len(identity)))
				if _, err := conn.Write(append(header[:], identity...)); err != nil {
					disconnected <- err
					return
				}
				var next [1]byte
				n, err := conn.Read(next[:])
				if n != 0 || !errors.Is(err, io.EOF) {
					disconnected <- fmt.Errorf("expected client close, read=%d err=%v", n, err)
					return
				}
				disconnected <- nil
			}()
			root := t.TempDir()
			mount := &mountCommand{}
			if err := mount.Init("-c", emptyConfig(t), "--metadata", filepath.Join(root, "meta.db"),
				"--backend-type", "spdk", "--spdk-socket", socket, "--new-volume",
				"--cache", "", "--codec", "none", "--worker-mode", "local", "--metadata-backup=false", "/mnt/test"); err != nil {
				t.Fatal(err)
			}
			if fail {
				mount.opts.cacheRoot = filepath.Join(root, "cache")
				mount.opts.cacheBytesText = "invalid"
			}
			runtime, err := Open(mount.opts)
			if fail && err == nil || !fail && err != nil {
				t.Fatalf("Open: %v", err)
			}
			if runtime != nil {
				if err := runtime.Close(); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case err := <-disconnected:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("owned SPDK connection not closed")
			}
		})
	}
}
