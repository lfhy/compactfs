//go:build linux

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

const metaAuthorityReverseInterruptEnv = "COMPACTFS_MIGRATION_AUTHORITY_REVERSE_INTERRUPT"

// TestMetaMigrationAuthorityReversePrepareInterruptProcess kills the real
// product reverse-genesis process while it is writing a large staging
// database. The source must remain byte-identical, the destination must not be
// published, and the deterministic staging residue must make a blind retry
// fail closed. Archiving that residue permits the same command to complete and
// be quarantined exactly once. This is same-host SIGKILL evidence, not
// cross-host or power-loss qualification.
func TestMetaMigrationAuthorityReversePrepareInterruptProcess(t *testing.T) {
	if os.Getenv(metaAuthorityReverseInterruptEnv) != "1" {
		t.Skip("set COMPACTFS_MIGRATION_AUTHORITY_REVERSE_INTERRUPT=1 for the real reverse prepare interruption gate")
	}
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(binary)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		t.Fatalf("product binary is not executable: %v %v", info, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	sourceRoot := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_REVERSE_SOURCE_ROOT")
	if sourceRoot == "" {
		sourceRoot = "/srv/compactfs-xfs/disk4"
	}
	destinationRoot := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_REVERSE_DESTINATION_ROOT")
	if destinationRoot == "" {
		destinationRoot = "/srv/compactfs-xfs/disk2"
	}
	for _, workRoot := range []string{sourceRoot, destinationRoot} {
		if err := os.MkdirAll(workRoot, 0700); err != nil {
			t.Fatal(err)
		}
		resolved, err := filepath.EvalSymlinks(workRoot)
		owned := workRoot == "/srv/compactfs-xfs/disk2" || workRoot == "/srv/compactfs-xfs/disk4" ||
			strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk2/") || strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk4/")
		if err != nil || resolved != workRoot || !owned {
			t.Fatalf("work root must be a symlink-free disk2/disk4 descendant: %s %v", workRoot, err)
		}
	}
	root, err := os.MkdirTemp(sourceRoot, "compactfs-reverse-source-")
	if err != nil {
		t.Fatal(err)
	}
	destinationWork, err := os.MkdirTemp(destinationRoot, "compactfs-reverse-destination-")
	if err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_REVERSE_KEEP") == "1"
	t.Cleanup(func() {
		if t.Failed() || keep {
			t.Logf("retained reverse interruption artifacts: source=%s destination=%s", root, destinationWork)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove reverse source artifacts: %v", err)
		}
		if err := os.RemoveAll(destinationWork); err != nil {
			t.Errorf("remove reverse destination artifacts: %v", err)
		}
	})
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", temp)
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0600); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "hashicorp", "authority.db")
	if err := os.MkdirAll(filepath.Dir(source), 0700); err != nil {
		t.Fatal(err)
	}
	writeReverseCLISource(t, source)
	db, err := bolt.Open(source, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	filler := bytes.Repeat([]byte{0x5a}, 16<<20)
	updateErr := db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte("reverse-interrupt-filler"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("payload"), filler)
	})
	if updateErr == nil {
		updateErr = db.Sync()
	}
	updateErr = errors.Join(updateErr, db.Close())
	if updateErr != nil {
		t.Fatal(updateErr)
	}
	beforeSHA, err := fileSHA256(source)
	if err != nil {
		t.Fatal(err)
	}
	sourceFile, err := os.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	cut, inspectErr := authority.InspectHashiCorpReverseCut(sourceFile)
	sourceFile.Close()
	if inspectErr != nil {
		t.Fatal(inspectErr)
	}
	destination := filepath.Join(destinationWork, "reverse-destination")
	quarantine := filepath.Join(destinationWork, "reverse-quarantine")
	stage := destination + ".authority-reverse-staging-" + cut.JournalSHA256[:16]
	args := []string{
		"server", "migration-authority-reverse", "prepare", "-c", emptyConfig,
		"--source", source, "--destination", destination, "--cluster-id", cut.ClusterID,
		"--node-id", "reverse-a", "--peer-node-id", "raft:reverse-a", "--incarnation", "reverse-interrupt-generation",
		"--epoch", fmt.Sprint(cut.SourceEpoch + 1), "--raft-cluster-id", "reverse-interrupt-raft",
		"--members", "reverse-a:1:100,reverse-b:1:20,reverse-c:1:10",
	}
	commandCtx, commandCancel := context.WithTimeout(ctx, 90*time.Second)
	command := exec.CommandContext(commandCtx, binary, args...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Start(); err != nil {
		commandCancel()
		t.Fatalf("start reverse prepare: %v", err)
	}
	exited := false
	defer func() {
		if !exited {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
		commandCancel()
	}()
	deadline := time.Now().Add(60 * time.Second)
	var copied int64
	for {
		if _, statErr := os.Stat(destination); statErr == nil {
			t.Fatalf("reverse prepare published before SIGKILL: %s", destination)
		}
		entries, readErr := os.ReadDir(stage)
		if readErr == nil {
			for _, entry := range entries {
				entryInfo, statErr := entry.Info()
				if statErr == nil && entryInfo.Size() >= 1<<20 {
					copied = entryInfo.Size()
					if err := command.Process.Signal(syscall.SIGKILL); err != nil {
						t.Fatalf("SIGKILL reverse prepare: %v", err)
					}
					goto killed
				}
			}
		} else if !errors.Is(readErr, os.ErrNotExist) {
			t.Fatalf("inspect reverse staging: %v", readErr)
		}
		if time.Now().After(deadline) {
			t.Fatalf("reverse prepare did not expose a partial staging copy: stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
killed:
	err = command.Wait()
	exited = true
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("reverse prepare wait=%v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("reverse prepare exit was not SIGKILL: %+v %v", status, err)
	}
	t.Logf("reverse prepare SIGKILL observed after %d staged bytes; stage=%s", copied, stage)
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SIGKILLed reverse prepare published destination: %v", err)
	}
	afterSHA, err := fileSHA256(source)
	if err != nil || afterSHA != beforeSHA {
		t.Fatalf("SIGKILLed reverse prepare changed source: before=%s after=%s err=%v", beforeSHA, afterSHA, err)
	}
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("SIGKILLed reverse prepare lost staging residue: %v", err)
	}
	if _, stderrText, retryErr := runMetaRestartCLIExpectFailure(t, ctx, root, temp, "reverse-prepare-retry", binary, args...); retryErr == nil {
		t.Fatalf("blind retry succeeded with staging residue: %s", stderrText)
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed retry published destination: %v", err)
	}
	archive := stage + ".interrupted-" + time.Now().UTC().Format("20060102T150405.000000000Z")
	if err := os.Rename(stage, archive); err != nil {
		t.Fatalf("archive staging residue: %v", err)
	}
	result := runMetaRestartCLI(t, ctx, root, temp, "reverse-prepare-after-archive", binary, args...)
	var prepared migrationAuthorityReverseResult
	if err := json.Unmarshal(bytes.TrimSpace(result.stdout), &prepared); err != nil {
		t.Fatalf("decode reverse prepare result %q: %v", result.stdout, err)
	}
	if prepared.Action != "prepare" || prepared.Manifest.Cut.Applied != cut.Applied ||
		prepared.Manifest.Destination.RaftClusterID != "reverse-interrupt-raft" {
		t.Fatalf("unexpected reverse prepare result: %+v", prepared)
	}
	if _, err := authority.ValidatePreparedHashiCorpReverseGenesis(destination); err != nil {
		t.Fatalf("validate prepared reverse destination: %v", err)
	}
	rollbackResult := runMetaRestartCLI(t, ctx, root, temp, "reverse-rollback", binary,
		"server", "migration-authority-reverse", "rollback", "-c", emptyConfig,
		"--destination", destination, "--quarantine", quarantine)
	var rolled migrationAuthorityReverseResult
	if err := json.Unmarshal(bytes.TrimSpace(rollbackResult.stdout), &rolled); err != nil {
		t.Fatalf("decode reverse rollback result %q: %v", rollbackResult.stdout, err)
	}
	if rolled.Action != "rollback" || !rolled.Quarantined || rolled.ManifestSHA256 != prepared.ManifestSHA256 {
		t.Fatalf("unexpected reverse rollback result: %+v", rolled)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reverse destination remains after rollback: %v", err)
	}
	if _, err := authority.ValidateQuarantinedHashiCorpReverseGenesis(quarantine); err != nil {
		t.Fatalf("validate reverse quarantine: %v", err)
	}
	if _, stderrText, err := runMetaRestartCLIExpectFailure(t, ctx, root, temp, "reverse-rollback-repeat", binary,
		"server", "migration-authority-reverse", "rollback", "-c", emptyConfig,
		"--destination", destination, "--quarantine", quarantine); err == nil {
		t.Fatalf("repeated reverse rollback succeeded: %s", stderrText)
	}
	if got, err := fileSHA256(source); err != nil || got != beforeSHA {
		t.Fatalf("reverse lifecycle changed source: before=%s after=%s err=%v", beforeSHA, got, err)
	}
	t.Logf("reverse prepare interruption recovery PASS source_entries=%d manifest=%s staged_bytes=%d archived=%s quarantine=%s",
		cut.EntryCount, prepared.ManifestSHA256, copied, filepath.Base(archive), quarantine)
}
