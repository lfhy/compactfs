//go:build ignore

// verify-vm-powerloss-client is the real CompactFS workload used inside the
// disposable VM owned by verify-vm-powerloss.py. It creates a local Native +
// Local backend volume, writes and confirms a deterministic file, and exits
// only after Close and SyncMetadata have returned. The runner kills QEMU after
// reading the confirmation line, then boots the same qcow2 overlay and invokes
// "verify" to reopen the volume and check bytes and namespace metadata.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

const (
	confirmedName = "confirmed.bin"
	reopenedName  = "reopened.bin"
)

var tokenPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

type receipt struct {
	Format         string `json:"format"`
	Status         string `json:"status"`
	Token          string `json:"token"`
	Round          int    `json:"round"`
	Path           string `json:"path"`
	VolumeRoot     string `json:"volume_root"`
	PayloadSHA256  string `json:"payload_sha256"`
	Bytes          int64  `json:"bytes"`
	Inode          uint64 `json:"inode"`
	Mode           uint32 `json:"mode"`
	VolumeID       string `json:"volume_id"`
	ChunkSize      int    `json:"chunk_size"`
	MetadataEngine string `json:"metadata_engine"`
	Codec          string `json:"codec"`
	GuestPID       int    `json:"guest_pid"`
	SyncBoundary   string `json:"sync_boundary"`
	ConfirmedAt    string `json:"confirmed_at"`
}

type metadataObservation struct {
	Present bool   `json:"present"`
	Inode   uint64 `json:"inode,omitempty"`
	Size    int64  `json:"size,omitempty"`
	Mode    uint32 `json:"mode,omitempty"`
	Kind    uint32 `json:"kind,omitempty"`
}

type verifyResult struct {
	Format           string              `json:"format"`
	Status           string              `json:"status"`
	Token            string              `json:"token"`
	Round            int                 `json:"round"`
	Path             string              `json:"path"`
	PayloadSHA256    string              `json:"payload_sha256"`
	Bytes            int64               `json:"bytes"`
	VolumeID         string              `json:"volume_id"`
	ChunkSize        int                 `json:"chunk_size"`
	FirstRead        metadataObservation `json:"first_read"`
	Rename           bool                `json:"rename_synced"`
	SecondRead       metadataObservation `json:"second_read"`
	OldNameAbsent    bool                `json:"old_name_absent_after_second_reopen"`
	ExactPayload     bool                `json:"exact_payload_matches"`
	MetadataMatched  bool                `json:"metadata_matches_receipt"`
	ReopenAfterClose bool                `json:"reopen_after_close"`
	Checks           map[string]bool     `json:"checks"`
	Failures         []string            `json:"failures,omitempty"`
	ReopenedAt       string              `json:"reopened_at"`
}

func utcNow() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func deterministicPayload(token string, round, size int) []byte {
	seed := sha256.Sum256([]byte("compactfs-vm-powerloss-v1\x00" + token + "\x00" + strconv.Itoa(round)))
	result := make([]byte, size)
	var counter [8]byte
	for block := 0; (block * sha256.Size) < size; block++ {
		binary.BigEndian.PutUint64(counter[:], uint64(block))
		digest := sha256.New()
		_, _ = digest.Write(seed[:])
		_, _ = digest.Write(counter[:])
		part := digest.Sum(nil)
		offset := block * sha256.Size
		copy(result[offset:], part)
	}
	return result
}

func digestBytes(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

func normalizeRoot(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", errors.New("volume root is required")
	}
	root, err := filepath.Abs(raw)
	if err != nil {
		return "", err
	}
	root = filepath.Clean(root)
	parent, base := filepath.Dir(root), filepath.Base(root)
	if base != "volume" || !strings.HasPrefix(filepath.Base(parent), "cpfs-powerloss-") {
		return "", errors.New("volume root must be a cpfs-powerloss-<token>/volume directory")
	}
	if root == string(filepath.Separator) || root == parent {
		return "", errors.New("unsafe volume root")
	}
	return root, nil
}

func validateToken(token string) error {
	if !tokenPattern.MatchString(token) {
		return errors.New("token must be 32 lowercase hexadecimal characters")
	}
	return nil
}

func openStorage(root string, create bool) (*core.FileSystem, error) {
	if !create {
		for _, path := range []string{root, filepath.Join(root, "metadata"), filepath.Join(root, "backend")} {
			info, err := os.Lstat(path)
			if err != nil {
				return nil, fmt.Errorf("required pre-crash path is missing: %s: %w", path, err)
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("required path is a symlink: %s", path)
			}
		}
	}
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		return nil, err
	}
	storage, err := core.New(option.Config{
		Metadata: &meta.Options{
			Path:       filepath.Join(root, "metadata"),
			Engine:     meta.EngineNative,
			SyncPolicy: meta.SyncAlways,
		},
		Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}},
	},
		option.WithChunkSize(64<<10),
		option.WithWorkers(2),
		option.WithWriteQueue(8),
		option.WithSyncBackend(true),
		option.WithRead(option.ReadConfig{}),
		option.WithoutMetadataBackup())
	if err != nil {
		return nil, err
	}
	return storage, nil
}

func writeConfirmed(root, token string, round, size, chunkSize, holdSeconds int) error {
	if size < 64<<10 || size > 64<<20 {
		return errors.New("size must be in 64KiB..64MiB")
	}
	if chunkSize != 64<<10 {
		return errors.New("the crash harness requires a 64KiB raw chunk window")
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return errors.New("volume root already exists")
		}
		return err
	}
	if err := os.Mkdir(root, 0o700); err != nil {
		return err
	}
	storage, err := openStorage(root, true)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = storage.Close()
		}
	}()
	volumeID := storage.VolumeID()
	openedChunkSize := storage.ChunkSize()
	if openedChunkSize != chunkSize {
		return fmt.Errorf("opened chunk size %d, want %d", openedChunkSize, chunkSize)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	payload := deterministicPayload(token, round, size)
	file, err := storage.CreateFile(ctx, 1, confirmedName, int64(len(payload)))
	if err != nil {
		return err
	}
	for offset := 0; offset < len(payload); {
		end := offset + chunkSize
		if end > len(payload) {
			end = len(payload)
		}
		n, writeErr := file.WriteAt(ctx, payload[offset:end], int64(offset))
		if writeErr != nil || n != end-offset {
			_ = file.Close(ctx)
			return fmt.Errorf("write [%d:%d]: wrote %d: %w", offset, end, n, errors.Join(writeErr, io.ErrShortWrite))
		}
		offset = end
	}
	entry, err := file.Stat(ctx)
	if err != nil {
		_ = file.Close(ctx)
		return err
	}
	if err := file.Sync(ctx, true); err != nil {
		_ = file.Close(ctx)
		return fmt.Errorf("backend sync before confirmation: %w", err)
	}
	if err := file.Close(ctx); err != nil {
		return fmt.Errorf("confirmed close: %w", err)
	}
	if err := storage.SyncMetadata(ctx); err != nil {
		return fmt.Errorf("metadata sync after close: %w", err)
	}
	final, err := storage.Lookup(ctx, 1, confirmedName)
	if err != nil {
		return err
	}
	if final.Inode != entry.Inode || final.Size != int64(len(payload)) {
		return errors.New("post-sync namespace metadata differs from the written file")
	}
	if err := storage.Close(); err != nil {
		return fmt.Errorf("confirmed storage close: %w", err)
	}
	closed = true
	result := receipt{
		Format:         "compactfs-vm-powerloss-client-v1",
		Status:         "confirmed",
		Token:          token,
		Round:          round,
		Path:           confirmedName,
		VolumeRoot:     root,
		PayloadSHA256:  digestBytes(payload),
		Bytes:          int64(len(payload)),
		Inode:          final.Inode,
		Mode:           final.Mode & 0o777,
		VolumeID:       volumeID,
		ChunkSize:      openedChunkSize,
		MetadataEngine: meta.EngineNative,
		Codec:          "raw",
		GuestPID:       os.Getpid(),
		SyncBoundary:   "WriteAt completed; File.Sync(backend=true), File.Close, SyncMetadata and FileSystem.Close returned",
		ConfirmedAt:    utcNow(),
	}
	encoder := json.NewEncoder(os.Stdout)
	if err := encoder.Encode(result); err != nil {
		return err
	}
	// stdout is an SSH pipe in the VM runner. fsync is not applicable to a pipe;
	// Encode has already completed the control-plane write when it returns.
	// The runner reads this single confirmation line and then SIGKILLs QEMU.
	// Keeping the process alive makes the reset occur with a live guest writer
	// even though its CompactFS handle and FileSystem have already closed.
	time.Sleep(time.Duration(holdSeconds) * time.Second)
	return nil
}

func readExact(ctx context.Context, storage *core.FileSystem, name string, expected []byte) (meta.Entry, string, error) {
	entry, err := storage.Lookup(ctx, 1, name)
	if err != nil {
		return meta.Entry{}, "", err
	}
	file, err := storage.OpenFile(ctx, 1, name)
	if err != nil {
		return meta.Entry{}, "", err
	}
	defer file.Close(ctx)
	buffer := make([]byte, 64<<10)
	actual := make([]byte, 0, len(expected))
	for {
		n, readErr := file.ReadAt(ctx, buffer, int64(len(actual)))
		if n > 0 {
			actual = append(actual, buffer[:n]...)
			if len(actual) > len(expected) {
				return meta.Entry{}, "", errors.New("file grew beyond expected payload")
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return meta.Entry{}, "", readErr
		}
		if n == 0 {
			return meta.Entry{}, "", io.ErrNoProgress
		}
	}
	if !bytes.Equal(actual, expected) {
		return meta.Entry{}, "", fmt.Errorf("payload differs: bytes=%d digest=%s", len(actual), digestBytes(actual))
	}
	return entry, digestBytes(actual), nil
}

func observe(entry meta.Entry) metadataObservation {
	return metadataObservation{Present: true, Inode: entry.Inode, Size: entry.Size, Mode: entry.Mode & 0o777, Kind: uint32(entry.Kind)}
}

func verifyConfirmed(root, token string, round, size, chunkSize int, expectedSHA, expectedVolume string, expectedInode uint64) (*verifyResult, error) {
	if size < 64<<10 || size > 64<<20 || chunkSize != 64<<10 {
		return nil, errors.New("verify size/chunk window differs from the fixed harness contract")
	}
	if len(expectedSHA) != sha256.Size*2 {
		return nil, errors.New("expected SHA-256 must be 64 hexadecimal characters")
	}
	if _, err := hex.DecodeString(expectedSHA); err != nil {
		return nil, errors.New("expected SHA-256 is not hexadecimal")
	}
	expected := deterministicPayload(token, round, size)
	if digestBytes(expected) != expectedSHA {
		return nil, errors.New("expected SHA-256 does not match the deterministic payload")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	result := &verifyResult{
		Format:        "compactfs-vm-powerloss-verify-v1",
		Status:        "verified",
		Token:         token,
		Round:         round,
		Path:          reopenedName,
		PayloadSHA256: expectedSHA,
		Bytes:         int64(size),
		Checks:        make(map[string]bool),
	}
	first, err := openStorage(root, false)
	if err != nil {
		return nil, err
	}
	result.VolumeID = first.VolumeID()
	result.ChunkSize = first.ChunkSize()
	result.Checks["volume_id"] = result.VolumeID == expectedVolume
	result.Checks["chunk_size"] = result.ChunkSize == chunkSize
	firstEntry, firstDigest, err := readExact(ctx, first, confirmedName, expected)
	if err != nil {
		_ = first.Close()
		return nil, fmt.Errorf("post-crash confirmed read: %w", err)
	}
	result.FirstRead = observe(firstEntry)
	result.Checks["confirmed_payload_exact"] = firstDigest == expectedSHA
	result.Checks["confirmed_metadata_inode"] = expectedInode == 0 || firstEntry.Inode == expectedInode
	result.Checks["confirmed_metadata_size"] = firstEntry.Size == int64(size)
	result.Checks["confirmed_metadata_mode"] = firstEntry.Mode&0o777 == 0o600
	result.Checks["confirmed_metadata_kind"] = firstEntry.Kind == meta.KindFile
	if err := first.RenameEntry(ctx, 1, confirmedName, 1, reopenedName); err != nil {
		_ = first.Close()
		return nil, err
	}
	if err := first.SyncMetadata(ctx); err != nil {
		_ = first.Close()
		return nil, fmt.Errorf("sync renamed namespace: %w", err)
	}
	if err := first.Close(); err != nil {
		return nil, fmt.Errorf("close after rename: %w", err)
	}
	result.Rename = true
	second, err := openStorage(root, false)
	if err != nil {
		return nil, fmt.Errorf("second reopen: %w", err)
	}
	secondEntry, secondDigest, err := readExact(ctx, second, reopenedName, expected)
	if err != nil {
		_ = second.Close()
		return nil, fmt.Errorf("second reopen read: %w", err)
	}
	result.SecondRead = observe(secondEntry)
	result.Checks["reopen_payload_exact"] = secondDigest == expectedSHA
	result.Checks["reopen_metadata_inode"] = secondEntry.Inode == firstEntry.Inode
	result.Checks["reopen_metadata_size"] = secondEntry.Size == int64(size)
	result.Checks["reopen_metadata_mode"] = secondEntry.Mode&0o777 == 0o600
	result.Checks["reopen_metadata_kind"] = secondEntry.Kind == meta.KindFile
	_, oldErr := second.Lookup(ctx, 1, confirmedName)
	result.OldNameAbsent = errors.Is(oldErr, meta.ErrNotFound)
	result.Checks["old_name_absent"] = result.OldNameAbsent
	if err := second.Close(); err != nil {
		return nil, fmt.Errorf("final close: %w", err)
	}
	result.ExactPayload = result.Checks["confirmed_payload_exact"] && result.Checks["reopen_payload_exact"]
	result.MetadataMatched = result.Checks["confirmed_metadata_inode"] && result.Checks["confirmed_metadata_size"] &&
		result.Checks["confirmed_metadata_mode"] && result.Checks["confirmed_metadata_kind"] &&
		result.Checks["reopen_metadata_inode"] && result.Checks["reopen_metadata_size"] &&
		result.Checks["reopen_metadata_mode"] && result.Checks["reopen_metadata_kind"] && result.OldNameAbsent
	result.ReopenAfterClose = result.Checks["reopen_payload_exact"] && result.Checks["old_name_absent"]
	result.ReopenedAt = utcNow()
	for name, passed := range result.Checks {
		if !passed {
			result.Failures = append(result.Failures, name)
		}
	}
	if len(result.Failures) > 0 {
		sort.Strings(result.Failures)
		result.Status = "failed"
		return result, fmt.Errorf("verification checks failed: %s", strings.Join(result.Failures, ", "))
	}
	return result, nil
}

func output(value any) error {
	return json.NewEncoder(os.Stdout).Encode(value)
}

func main() {
	var err error
	defer func() {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}()
	if len(os.Args) < 2 {
		err = errors.New("usage: verify-vm-powerloss-client prepare|verify ...")
		return
	}
	mode := os.Args[1]
	flags := flag.NewFlagSet(mode, flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	root := flags.String("root", "", "owned cpfs-powerloss-<token>/volume path")
	token := flags.String("token", "", "32 lowercase hexadecimal run token")
	round := flags.Int("round", 0, "one-based round number")
	size := flags.Int("size-bytes", 1<<20, "deterministic payload bytes")
	chunkSize := flags.Int("chunk-bytes", 64<<10, "raw chunk window")
	expectedSHA := flags.String("expect-sha256", "", "confirmation payload SHA-256")
	expectedVolume := flags.String("expect-volume-id", "", "confirmation volume ID")
	expectedInode := flags.Uint64("expect-inode", 0, "confirmation inode")
	holdSeconds := flags.Int("hold-seconds", 600, "stay alive after confirmation while the runner kills QEMU")
	if err = flags.Parse(os.Args[2:]); err != nil {
		return
	}
	if flags.NArg() != 0 || *round < 1 || *round > 100 || *holdSeconds < 1 || *holdSeconds > 3600 {
		err = errors.New("unexpected arguments or invalid round/hold interval")
		return
	}
	if err = validateToken(*token); err != nil {
		return
	}
	normalized, normalizeErr := normalizeRoot(*root)
	if normalizeErr != nil {
		err = normalizeErr
		return
	}
	switch mode {
	case "prepare":
		err = writeConfirmed(normalized, *token, *round, *size, *chunkSize, *holdSeconds)
	case "verify":
		if *expectedVolume == "" {
			err = errors.New("--expect-volume-id is required for verify")
			return
		}
		var result *verifyResult
		var verifyErr error
		result, verifyErr = verifyConfirmed(normalized, *token, *round, *size, *chunkSize, *expectedSHA, *expectedVolume, *expectedInode)
		if result != nil {
			if outputErr := output(result); outputErr != nil {
				err = outputErr
				return
			}
		}
		if verifyErr != nil {
			err = verifyErr
		}
	default:
		err = errors.New("mode must be prepare or verify")
	}
}
