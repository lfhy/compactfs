//go:build ignore

// Command verify-open-handle holds a real remote CompactFS file descriptor
// across rename and unlink, recording server-observed link count and data
// after each transition. It is built only by the weighted-cluster verifier.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
)

type stage struct {
	Name      string `json:"name"`
	Inode     uint64 `json:"inode"`
	Nlink     uint32 `json:"nlink"`
	Size      int64  `json:"size"`
	ReadBytes int    `json:"read_bytes"`
	Matches   bool   `json:"matches"`
	SHA256    string `json:"sha256"`
}

type finalResult struct {
	Inode    uint64  `json:"inode"`
	Stages   []stage `json:"stages"`
	Closed   bool    `json:"closed"`
	Verified bool    `json:"verified"`
}

func main() {
	server := flag.String("server", "", "Gateway URL")
	credentials := flag.String("credentials", "", "client credential JSON")
	path := flag.String("path", "", "file path to hold open")
	payload := flag.String("payload", "", "expected file body")
	state := flag.String("state", "", "private transition state directory")
	flag.Parse()

	if *server == "" || *credentials == "" || *path == "" || *payload == "" || *state == "" {
		fmt.Fprintln(os.Stderr, "all flags are required")
		os.Exit(2)
	}
	if err := run(*server, *credentials, *path, *payload, *state); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(server, credentials, path, payloadPath, state string) error {
	want, err := os.ReadFile(payloadPath)
	if err != nil {
		return fmt.Errorf("read expected payload: %w", err)
	}
	info, err := os.Lstat(state)
	if err != nil {
		return fmt.Errorf("inspect state directory: %w", err)
	}
	if !info.IsDir() {
		return errors.New("state path is not a directory")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cfg, err := cluster.LoadConfig(credentials)
	if err != nil {
		return fmt.Errorf("load cluster credentials: %w", err)
	}
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
		Server:          server,
		ClusterID:       cfg.ClusterID,
		NodeID:          cfg.MetaNodeID,
		AccessKeyID:     cfg.AccessKeyID,
		SecretAccessKey: cfg.SecretAccessKey,
		NamespaceID:     cfg.NamespaceID,
		DataRoute:       "proxy",
	})
	if err != nil {
		return fmt.Errorf("dial cluster: %w", err)
	}
	defer client.Close()

	entry, err := client.Lookup(ctx, 1, path)
	if err != nil {
		return fmt.Errorf("lookup %q: %w", path, err)
	}
	file, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		return fmt.Errorf("open inode %d: %w", entry.Inode, err)
	}
	defer func() {
		if file != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = file.Close(closeCtx)
		}
	}()

	stages := make([]stage, 0, 3)
	initial, err := capture(ctx, file, want, "open")
	if err != nil {
		return err
	}
	stages = append(stages, initial)
	if err := writeState(filepath.Join(state, "ready.json"), initial); err != nil {
		return err
	}

	if err := waitMarker(filepath.Join(state, "rename"), 30*time.Second); err != nil {
		return err
	}
	renamed, err := capture(ctx, file, want, "after-rename")
	if err != nil {
		return err
	}
	stages = append(stages, renamed)
	if err := writeState(filepath.Join(state, "after-rename.json"), renamed); err != nil {
		return err
	}

	if err := waitMarker(filepath.Join(state, "unlink"), 30*time.Second); err != nil {
		return err
	}
	unlinked, err := capture(ctx, file, want, "after-unlink")
	if err != nil {
		return err
	}
	stages = append(stages, unlinked)
	if err := writeState(filepath.Join(state, "after-unlink.json"), unlinked); err != nil {
		return err
	}

	if err := waitMarker(filepath.Join(state, "close"), 30*time.Second); err != nil {
		return err
	}
	closeErr := file.Close(ctx)
	if closeErr == nil {
		file = nil
	}
	result := finalResult{
		Inode:    entry.Inode,
		Stages:   stages,
		Closed:   closeErr == nil,
		Verified: closeErr == nil && initial.Inode == renamed.Inode && initial.Inode == unlinked.Inode,
	}
	if err := writeState(filepath.Join(state, "final.json"), result); err != nil {
		return err
	}
	if closeErr != nil {
		return fmt.Errorf("close held file: %w", closeErr)
	}
	if !result.Verified {
		return errors.New("held inode changed across rename or unlink")
	}
	return nil
}

func capture(ctx context.Context, file core.DataFile, want []byte, name string) (stage, error) {
	entry, err := file.Stat(ctx)
	if err != nil {
		return stage{}, fmt.Errorf("stat held file at %s: %w", name, err)
	}
	if entry.Inode != file.Inode() {
		return stage{}, fmt.Errorf("held inode changed at %s: stat=%d handle=%d", name, entry.Inode, file.Inode())
	}
	if entry.Size < 0 || entry.Size > 32<<20 {
		return stage{}, fmt.Errorf("unexpected held file size at %s: %d", name, entry.Size)
	}
	if entry.Size != int64(len(want)) {
		return stage{}, fmt.Errorf("held file size changed at %s: got=%d want=%d", name, entry.Size, len(want))
	}
	data := make([]byte, int(entry.Size))
	offset := 0
	for offset < len(data) {
		n, readErr := file.ReadAt(ctx, data[offset:], int64(offset))
		offset += n
		if readErr == io.EOF {
			if offset != len(data) {
				return stage{}, fmt.Errorf("short held read at %s: got=%d want=%d", name, offset, len(data))
			}
			readErr = nil
		}
		if readErr != nil {
			return stage{}, fmt.Errorf("read held file at %s: %w", name, readErr)
		}
		if n == 0 {
			return stage{}, fmt.Errorf("held read made no progress at %s offset=%d", name, offset)
		}
	}
	digest := sha256.Sum256(data)
	return stage{
		Name:      name,
		Inode:     entry.Inode,
		Nlink:     entry.Nlink,
		Size:      entry.Size,
		ReadBytes: offset,
		Matches:   bytes.Equal(data, want),
		SHA256:    hex.EncodeToString(digest[:]),
	}, nil
}

func waitMarker(path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		info, err := os.Lstat(path)
		if err == nil && info.Mode().IsRegular() {
			return nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("inspect marker %q: %w", path, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for marker %q", path)
}

func writeState(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("encode state %q: %w", path, err)
	}
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("refusing existing state file %q", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect state file %q: %w", path, err)
	}
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create state temp %q: %w", tmp, err)
	}
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := file.Write(append(data, '\n')); err != nil {
		_ = file.Close()
		return fmt.Errorf("write state temp %q: %w", tmp, err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync state temp %q: %w", tmp, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close state temp %q: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("publish state %q: %w", path, err)
	}
	ok = true
	return nil
}
