//go:build ignore

// Mount only an existing native service through the public SDK. The Python
// runner owns output/mnt and metadata.db; no native service or device lifecycle
// is managed here. Build the identical source against each compared Go revision.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	exportfuse "github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/stat"
)

func run() (result error) {
	output := flag.String("output", "", "existing directory owned by benchmark-native-fuse.py; mounts output/mnt")
	socket := flag.String("spdk-socket", "", "existing native object socket; never started or stopped")
	identity := flag.String("spdk-expected-identity", "", "required persistent native identity")
	prefix := flag.String("spdk-prefix", "", "required private object namespace")
	connections := flag.Int("spdk-max-conns", 64, "single shared native connection pool")
	members := flag.Int("array-shared-members", 0, "0 for direct native, otherwise logical Prefix members sharing the same service")
	arrayID := flag.String("array-id", "", "stable Array identity")
	arrayLevel := flag.String("array-level", "raid0", "Array algorithm")
	arrayTemp := flag.String("array-temp", "", "Array spool directory")
	arrayParallel := flag.Int("array-parallel", 8, "Array fan-out limit")
	readCache := flag.Int64("read-cache-mib", 512, "decoded cache MiB")
	readWorkers := flag.Int("read-workers", 32, "bounded read workers")
	flag.Parse()
	if *output == "" || *socket == "" || *identity == "" || *prefix == "" || (*members != 0 && (*members < 2 || *members > 256)) || *readCache < 0 || *readWorkers < 1 {
		return errors.New("need owned output, native socket/identity/prefix, valid members and read settings")
	}
	if path.Clean(*prefix) != *prefix || strings.HasPrefix(*prefix, "/") || *prefix == "." || *prefix == ".." || strings.HasPrefix(*prefix, "../") {
		return errors.New("prefix must be a clean relative namespace")
	}
	root, err := filepath.Abs(*output)
	if err != nil {
		return err
	}
	ownerData, err := os.ReadFile(filepath.Join(root, "owner.json"))
	if err != nil {
		return err
	}
	var owner struct {
		Kind   string `json:"kind"`
		Prefix string `json:"spdk_prefix"`
		Nonce  string `json:"namespace_nonce"`
	}
	if err := json.Unmarshal(ownerData, &owner); err != nil || owner.Kind != "compactfs-native-fuse-benchmark-v1" {
		return errors.New("output is not owned by benchmark-native-fuse.py")
	}
	nonce, err := hex.DecodeString(owner.Nonce)
	if err != nil || len(nonce) != 16 || owner.Prefix != *prefix || !strings.HasSuffix(*prefix, "/run-"+owner.Nonce) {
		return errors.New("native namespace must match the runner's random owner record")
	}
	ctx := context.Background()
	client, err := backend.NewSPDK(ctx, backend.SPDKConfig{Socket: *socket, MaxConns: *connections, ExpectedIdentity: *identity})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, client.Close()) }()
	var objects backend.Backend = backend.Prefix{Base: client, Prefix: *prefix}
	if *members > 0 {
		id := *arrayID
		if id == "" {
			id = filepath.Base(root)
		}
		temp := *arrayTemp
		if temp == "" {
			temp = filepath.Join(root, "array-temp")
		}
		if err := os.MkdirAll(temp, 0700); err != nil {
			return err
		}
		opts := backend.ArrayOptions{ID: id, Level: *arrayLevel, TempDir: temp, Parallel: *arrayParallel}
		for i := range *members {
			opts.Members = append(opts.Members, backend.ArrayMember{ID: "member" + strconv.Itoa(i), Backend: backend.Prefix{Base: client, Prefix: *prefix + "/member" + strconv.Itoa(i)}})
		}
		array, err := backend.NewArray(ctx, opts)
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, array.Close()) }()
		objects = array
	}
	storage, err := core.New(option.Config{
		Metadata:  &meta.Options{Path: filepath.Join(root, "metadata.db")},
		Chunks:    &chunk.Store{Backend: objects, Codec: codec.Raw{}},
		ChunkSize: 4 << 20, Workers: 32, WriteQueue: 128, SyncBackend: true,
		Read: &option.ReadConfig{CacheBytes: *readCache << 20, Workers: *readWorkers, Ahead: 0},
	})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, storage.Close()) }()
	mount := filepath.Join(root, "mnt")
	diagnostics, err := stat.Listen(mount, storage)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, diagnostics.Close()) }()
	server, err := exportfuse.Mount(storage, mount, exportfuse.Options{Mount: gofuse.MountOptions{AllowOther: os.Geteuid() == 0, MaxWrite: 1 << 20, FsName: "compactfs", Name: "compactfs"}})
	if err != nil {
		return err
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, os.Interrupt)
	defer signal.Stop(signals)
	done := make(chan struct{})
	go func() { server.Wait(); close(done) }()
	fmt.Printf("SDK mounted %s; %d logical Array members; native identity %s\n", mount, *members, client.StorageIdentity())
	select {
	case <-done:
	case <-signals:
		result = errors.Join(result, server.Unmount())
		<-done // Never close the borrowed core while FUSE is still serving.
	}
	return result
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
