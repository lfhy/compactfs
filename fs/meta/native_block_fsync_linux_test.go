//go:build linux

package meta

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	blockFaultMountEnv     = "CPFS_NATIVE_BLOCK_FAULT_MOUNT"
	blockFaultCoordEnv     = "CPFS_NATIVE_BLOCK_FAULT_COORD"
	blockFaultTokenEnv     = "CPFS_NATIVE_BLOCK_FAULT_TOKEN"
	blockFaultMapperEnv    = "CPFS_NATIVE_BLOCK_FAULT_MAPPER"
	blockFaultPhaseEnv     = "CPFS_NATIVE_BLOCK_FAULT_PHASE"
	blockFaultTimeoutEnv   = "CPFS_NATIVE_BLOCK_FAULT_TIMEOUT"
	blockFaultMetadataName = "metadata"
)

var blockFaultTokenPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
var blockFaultRunNamePattern = regexp.MustCompile(`^cpfs-blockfault-([0-9a-f]{32})$`)

type nativeBlockFaultConfig struct {
	mount, directory, coord, token, mapper, phase string
	timeout                                       time.Duration
}

// TestNativeCheckpointBlockFaultInjection is an opt-in integration test.
// The external runner provisions a private mount namespace, a uniquely-owned
// loop/dm-flakey device and an ext4 mount. Until that runner is invoked, the
// test only skips and never creates a device, mount or other host resource.
// The test injects a real block-layer fsync error or write-drop; it does not
// emulate physical power loss, torn writes, cache reordering or a reboot.
func TestNativeCheckpointBlockFaultInjection(t *testing.T) {
	if os.Getenv(blockFaultMountEnv) == "" {
		t.Skip("block-fault integration test requires scripts/verify-native-block-fsync.py")
	}
	cfg := loadNativeBlockFaultConfig(t)
	switch cfg.phase {
	case "inject":
		runNativeCheckpointBlockFault(t, cfg)
	case "inject-drop":
		runNativeCheckpointDropKill(t, cfg)
	case "verify-cold":
		runNativeBlockFaultColdVerify(t, cfg)
	default:
		t.Fatalf("unknown block-fault phase %q", cfg.phase)
	}
}

func loadNativeBlockFaultConfig(t *testing.T) nativeBlockFaultConfig {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Fatal("block-fault integration test must run as root under its private mount namespace")
	}
	cfg := nativeBlockFaultConfig{
		mount:  os.Getenv(blockFaultMountEnv),
		coord:  os.Getenv(blockFaultCoordEnv),
		token:  os.Getenv(blockFaultTokenEnv),
		mapper: os.Getenv(blockFaultMapperEnv),
		phase:  os.Getenv(blockFaultPhaseEnv),
	}
	if cfg.mount == "" || cfg.coord == "" || cfg.mapper == "" || cfg.phase == "" || !blockFaultTokenPattern.MatchString(cfg.token) {
		t.Fatal("incomplete or invalid CPFS_NATIVE_BLOCK_FAULT_* environment")
	}
	for name, path := range map[string]string{"mount": cfg.mount, "coordinator": cfg.coord, "mapper": cfg.mapper} {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			t.Fatalf("%s path is not absolute and clean: %q", name, path)
		}
	}
	validateBlockFaultLayout(t, cfg)
	cfg.directory = filepath.Join(cfg.mount, blockFaultMetadataName)
	timeout := 30 * time.Second
	if raw := os.Getenv(blockFaultTimeoutEnv); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed < 5*time.Second || parsed > 2*time.Minute {
			t.Fatalf("invalid block-fault timeout %q", raw)
		}
		timeout = parsed
	}
	cfg.timeout = timeout
	validateBlockFaultMount(t, cfg)
	validateBlockFaultDirectory(t, cfg.coord, false)
	return cfg
}

func validateBlockFaultLayout(t *testing.T, cfg nativeBlockFaultConfig) {
	t.Helper()
	runRoot := filepath.Dir(cfg.mount)
	match := blockFaultRunNamePattern.FindStringSubmatch(filepath.Base(runRoot))
	if filepath.Dir(runRoot) != "/srv/compactfs-xfs/disk4" || match == nil || match[1] != cfg.token {
		t.Fatalf("block-fault paths are not under the uniquely-owned disk4 run root: mount=%q token=%q", cfg.mount, cfg.token)
	}
	if filepath.Dir(cfg.mount) != runRoot || filepath.Base(cfg.mount) != "mount" {
		t.Fatalf("block-fault mount is not the owned run-root mount directory: %q", cfg.mount)
	}
	if cfg.coord != filepath.Join(runRoot, "coord") {
		t.Fatalf("block-fault coordinator is not the owned run-root coordination directory: %q", cfg.coord)
	}
	if cfg.mapper != filepath.Join("/dev/mapper", filepath.Base(runRoot)) {
		t.Fatalf("block-fault mapper does not match the owned unique dm name: %q", cfg.mapper)
	}
}

func validateBlockFaultMount(t *testing.T, cfg nativeBlockFaultConfig) {
	t.Helper()
	info, err := os.Lstat(cfg.mount)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("block-fault mount is not a real directory: info=%v err=%v", info, err)
	}
	resolved, err := filepath.EvalSymlinks(cfg.mount)
	if err != nil || resolved != cfg.mount {
		t.Fatalf("block-fault mount resolves through another path: resolved=%q err=%v", resolved, err)
	}
	mapper, err := filepath.EvalSymlinks(cfg.mapper)
	if err != nil || !filepath.IsAbs(mapper) {
		t.Fatalf("resolve owned mapper %q: %v", cfg.mapper, err)
	}
	records, err := readBlockFaultMounts(cfg.mount)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].fstype != "ext4" {
		t.Fatalf("expected exactly one ext4 mount at %q: %+v", cfg.mount, records)
	}
	if records[0].source != cfg.mapper && records[0].source != mapper {
		t.Fatalf("mount source %q is not owned mapper %q (%q)", records[0].source, cfg.mapper, mapper)
	}
}

type blockFaultMountRecord struct {
	source, fstype, target string
}

func readBlockFaultMounts(target string) ([]blockFaultMountRecord, error) {
	raw, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	var records []blockFaultMountRecord
	for _, line := range strings.Split(string(raw), "\n") {
		before, after, found := strings.Cut(line, " - ")
		if !found {
			continue
		}
		fields, extra := strings.Fields(before), strings.Fields(after)
		if len(fields) < 6 || len(extra) < 3 || unescapeBlockFaultMount(fields[4]) != target {
			continue
		}
		records = append(records, blockFaultMountRecord{
			source: unescapeBlockFaultMount(extra[1]),
			fstype: unescapeBlockFaultMount(extra[0]),
			target: unescapeBlockFaultMount(fields[4]),
		})
	}
	return records, nil
}

func unescapeBlockFaultMount(value string) string {
	var result strings.Builder
	for index := 0; index < len(value); index++ {
		if value[index] == '\\' && index+3 < len(value) &&
			value[index+1] >= '0' && value[index+1] <= '7' &&
			value[index+2] >= '0' && value[index+2] <= '7' &&
			value[index+3] >= '0' && value[index+3] <= '7' {
			octal, _ := strconv.ParseUint(value[index+1:index+4], 8, 8)
			result.WriteByte(byte(octal))
			index += 3
			continue
		}
		result.WriteByte(value[index])
	}
	return result.String()
}

func validateBlockFaultDirectory(t *testing.T, path string, missing bool) {
	t.Helper()
	info, err := os.Lstat(path)
	if missing {
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected absent owned path %q: info=%v err=%v", path, info, err)
		}
		return
	}
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("owned coordination path is not a real directory: info=%v err=%v", info, err)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		t.Fatalf("coordination path resolves through another path: resolved=%q err=%v", resolved, err)
	}
}

type nativeBlockFaultCoordinator struct {
	directory, token string
	timeout          time.Duration
}

func newNativeBlockFaultCoordinator(t *testing.T, cfg nativeBlockFaultConfig) *nativeBlockFaultCoordinator {
	t.Helper()
	return &nativeBlockFaultCoordinator{directory: cfg.coord, token: cfg.token, timeout: cfg.timeout}
}

func (c *nativeBlockFaultCoordinator) path(event string) (string, error) {
	if !regexp.MustCompile(`^[a-z0-9-]+$`).MatchString(event) {
		return "", fmt.Errorf("invalid block-fault event %q", event)
	}
	return filepath.Join(c.directory, c.token+"."+event), nil
}

func (c *nativeBlockFaultCoordinator) publish(event, body string) error {
	path, err := c.path(event)
	if err != nil {
		return err
	}
	if len(body) > 16<<10 {
		return fmt.Errorf("block-fault event %q body is too large", event)
	}
	// Readers poll event paths from another process. Publish only a complete
	// body with an atomic no-clobber hard link so a reader cannot observe the
	// newly-created path between creation and the first write.
	file, err := os.CreateTemp(c.directory, "."+c.token+"."+event+".tmp-*")
	if err != nil {
		return fmt.Errorf("create block-fault event %q: %w", event, err)
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)
	_, writeErr := io.WriteString(file, body)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		return errors.Join(writeErr, closeErr)
	}
	if err := os.Link(tempPath, path); err != nil {
		return fmt.Errorf("publish block-fault event %q: %w", event, err)
	}
	return nil
}

func (c *nativeBlockFaultCoordinator) wait(event string) (string, error) {
	path, err := c.path(event)
	if err != nil {
		return "", err
	}
	deadline := time.Now().Add(c.timeout)
	for {
		file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if err == nil {
			body, readErr := io.ReadAll(io.LimitReader(file, (16<<10)+1))
			closeErr := file.Close()
			if readErr != nil || closeErr != nil {
				return "", errors.Join(readErr, closeErr)
			}
			if len(body) > 16<<10 {
				return "", fmt.Errorf("block-fault event %q body is too large", event)
			}
			return string(body), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("read block-fault event %q: %w", event, err)
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("timed out waiting for block-fault event %q", event)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func runNativeCheckpointBlockFault(t *testing.T, cfg nativeBlockFaultConfig) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), cfg.timeout)
	defer cancel()
	coord := newNativeBlockFaultCoordinator(t, cfg)
	validateBlockFaultDirectory(t, cfg.directory, true)
	engine, err := OpenNative(cfg.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	open := true
	defer func() {
		if open {
			_ = engine.Close()
		}
	}()
	baseValue := "base-" + cfg.token
	tailValue := "tail-" + cfg.token
	if err := engine.Update(ctx, func(tx Tx) error {
		if err := tx.Put([]byte("blockfault"), []byte("base"), []byte(baseValue)); err != nil {
			return err
		}
		return tx.Put([]byte("blockfault"), []byte("tail"), []byte(tailValue))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Sync(ctx); err != nil {
		t.Fatalf("make baseline durable: %v", err)
	}

	originalSyncDirectory := engine.syncDirectory
	var coordinationErr error
	var directorySyncErr error
	armed := false
	engine.syncDirectory = func(path string) error {
		if path != cfg.directory || armed {
			return originalSyncDirectory(path)
		}
		armed = true
		if err := coord.publish("pre-directory-sync", cfg.token); err != nil {
			coordinationErr = err
			return err
		}
		response, err := coord.wait("armed")
		if err != nil {
			coordinationErr = err
			return err
		}
		if strings.TrimSpace(response) != cfg.token {
			coordinationErr = fmt.Errorf("block-fault runner armed the wrong token: %q", response)
			return coordinationErr
		}
		directorySyncErr = originalSyncDirectory(path)
		body := "success"
		if directorySyncErr != nil {
			body = "error=" + directorySyncErr.Error()
		}
		if err := coord.publish("directory-sync-result", body); err != nil {
			coordinationErr = err
			return errors.Join(directorySyncErr, err)
		}
		return directorySyncErr
	}
	compactErr := engine.Compact(ctx)
	engine.syncDirectory = originalSyncDirectory
	if coordinationErr != nil {
		t.Fatalf("block-fault coordination failed: %v", coordinationErr)
	}
	if compactErr == nil {
		t.Fatal("checkpoint Compact succeeded while the directory fsync was armed to fail")
	}
	if !errors.Is(compactErr, syscall.EIO) {
		t.Fatalf("checkpoint Compact did not surface the real block-layer EIO: %v", compactErr)
	}
	if directorySyncErr == nil || !errors.Is(directorySyncErr, syscall.EIO) {
		t.Fatalf("directory fsync did not observe block-layer EIO: %v", directorySyncErr)
	}
	if _, err := coord.wait("restored"); err != nil {
		t.Fatalf("runner did not restore the block device: %v", err)
	}
	if err := engine.Barrier(ctx); err == nil || !errors.Is(err, syscall.EIO) {
		t.Fatalf("failed checkpoint did not poison the engine with its EIO: %v", err)
	}
	closeErr := engine.Close()
	open = false
	if closeErr == nil || !errors.Is(closeErr, syscall.EIO) {
		t.Fatalf("Close did not preserve the checkpoint EIO: %v", closeErr)
	}
	if err := coord.publish("inject-complete", cfg.token); err != nil {
		t.Fatal(err)
	}
}

func runNativeCheckpointDropKill(t *testing.T, cfg nativeBlockFaultConfig) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), cfg.timeout)
	defer cancel()
	coord := newNativeBlockFaultCoordinator(t, cfg)
	validateBlockFaultDirectory(t, cfg.directory, true)
	engine, err := OpenNative(cfg.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	open := true
	defer func() {
		if open {
			_ = engine.Close()
		}
	}()
	if err := engine.Update(ctx, func(tx Tx) error {
		if err := tx.Put([]byte("blockfault"), []byte("base"), []byte("base-"+cfg.token)); err != nil {
			return err
		}
		return tx.Put([]byte("blockfault"), []byte("tail"), []byte("tail-"+cfg.token))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Sync(ctx); err != nil {
		t.Fatalf("make drop-write baseline durable: %v", err)
	}

	originalSyncDirectory := engine.syncDirectory
	var coordinationErr error
	armed := false
	engine.syncDirectory = func(path string) error {
		if path != cfg.directory || armed {
			return originalSyncDirectory(path)
		}
		armed = true
		if err := coord.publish("pre-directory-sync", cfg.token); err != nil {
			coordinationErr = err
			return err
		}
		response, err := coord.wait("armed")
		if err != nil {
			coordinationErr = err
			return err
		}
		if strings.TrimSpace(response) != cfg.token {
			coordinationErr = fmt.Errorf("drop-write runner armed the wrong token: %q", response)
			return coordinationErr
		}
		directorySyncErr := originalSyncDirectory(path)
		body := "success"
		if directorySyncErr != nil {
			body = "error=" + directorySyncErr.Error()
		}
		if err := coord.publish("directory-sync-result", body); err != nil {
			coordinationErr = err
			return errors.Join(directorySyncErr, err)
		}
		return directorySyncErr
	}
	compactErr := engine.Compact(ctx)
	engine.syncDirectory = originalSyncDirectory
	if coordinationErr != nil {
		t.Fatalf("drop-write coordination failed: %v", coordinationErr)
	}
	if compactErr != nil {
		t.Fatalf("dm-flakey drop_writes unexpectedly failed Compact instead of accepting and dropping: %v", compactErr)
	}
	// The runner owns the SIGKILL. Remaining here after its bounded crash
	// barrier would invalidate the "process crashed after Compact" scenario.
	if err := coord.publish("checkpoint-returned", cfg.token); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.wait("crash-now"); err != nil {
		t.Fatalf("drop-write runner did not kill the process after Compact: %v", err)
	}
	open = false
	t.Fatal("drop-write runner barrier returned without SIGKILL")
}

func runNativeBlockFaultColdVerify(t *testing.T, cfg nativeBlockFaultConfig) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), cfg.timeout)
	defer cancel()
	coord := newNativeBlockFaultCoordinator(t, cfg)
	validateBlockFaultDirectory(t, cfg.directory, false)
	engine, err := OpenNative(cfg.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatalf("cold reopen after remount: %v", err)
	}
	baseValue := "base-" + cfg.token
	tailValue := "tail-" + cfg.token
	if err := engine.View(ctx, func(tx ReadTx) error {
		for key, want := range map[string]string{"base": baseValue, "tail": tailValue} {
			got, err := tx.Get([]byte("blockfault"), []byte(key))
			if err != nil {
				return err
			}
			if string(got) != want {
				return fmt.Errorf("cold recovery %q=%q, want %q", key, got, want)
			}
		}
		return nil
	}); err != nil {
		_ = engine.Close()
		t.Fatalf("verify cold reopen after remount: %v", err)
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put([]byte("blockfault"), []byte("post-remount"), []byte(cfg.token))
	}); err != nil {
		_ = engine.Close()
		t.Fatalf("write after cold recovery: %v", err)
	}
	if err := engine.Sync(ctx); err != nil {
		_ = engine.Close()
		t.Fatalf("sync after cold recovery: %v", err)
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("close after cold recovery: %v", err)
	}
	if err := coord.publish("cold-verify-ok", cfg.token); err != nil {
		t.Fatal(err)
	}
}
