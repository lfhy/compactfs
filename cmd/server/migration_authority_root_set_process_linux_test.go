//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestMigrationAuthorityRootSetProductCLIResumesAfterSIGKILL kills the real
// product prepare command after at least one deterministic destination root has
// been published. The same command must validate that partial evidence and the
// remaining staging roots, finish the missing members, and leave the stopped
// source unchanged. This is same-host process evidence, not a cross-directory
// transaction or a power-loss claim.
func TestMigrationAuthorityRootSetProductCLIResumesAfterSIGKILL(t *testing.T) {
	if os.Getenv("COMPACTFS_META_ROOT_SET_SIGKILL") != "1" {
		t.Skip("set COMPACTFS_META_ROOT_SET_SIGKILL=1 to run the real product SIGKILL lifecycle")
	}
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	info, err := os.Stat(binary)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&0111 == 0 {
		t.Fatalf("product binary is not a regular executable: %v", err)
	}
	workRoot := os.Getenv("CPFS_META_ROOT_SET_WORK_ROOT")
	if workRoot == "" {
		t.Fatal("CPFS_META_ROOT_SET_WORK_ROOT must name an isolated disk2/disk4 root")
	}
	workRoot, err = filepath.Abs(workRoot)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk2/") && !strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk4/") {
		t.Fatalf("root-set process root must be under disk2 or disk4: %s", workRoot)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-root-set-sigkill-")
	if err != nil {
		t.Fatal(err)
	}
	retain := os.Getenv("COMPACTFS_META_ROOT_SET_RETAIN") == "1"
	t.Cleanup(func() {
		if !retain {
			_ = os.RemoveAll(root)
		}
	})
	t.Logf("root=%s", root)

	source := filepath.Join(root, "source")
	a, err := authority.Open(authority.Config{
		Directory: source, ClusterID: "root-set-sigkill-cluster", NodeID: "source", PeerNodeID: "raft:source",
		Incarnation: "root-set-sigkill-incarnation", Epoch: 7, Role: authority.Follower,
		Engine: authority.EngineWeightedRaft, EngineVersion: authority.EngineVersionV1, Weighted: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	migration, err := authority.PlanAuthorityMigrationTo(source, authority.EngineHashiCorpRaft, time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}

	const memberCount = 128
	members := make([]authority.HashiCorpTargetMember, memberCount)
	destinations := make(map[string]string, memberCount)
	for i := range members {
		id := fmt.Sprintf("member-%03d", i)
		members[i] = authority.HashiCorpTargetMember{
			NodeID: id, Address: fmt.Sprintf("127.0.0.1:%d", 30000+i), PeerNodeID: "raft:" + id,
			Incarnation: migration.Source.Incarnation, Epoch: migration.Source.Epoch,
			CertificateFingerprint: fmt.Sprintf("%064x", i+1),
		}
		destinations[id] = filepath.Join(root, "destinations", id)
	}
	target, err := authority.NewHashiCorpTargetManifest(migration, migration.Source.ClusterID, "root-set-sigkill-group", 1, migration.Source.Epoch, members, time.Date(2026, 12, 10, 16, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	targetPath := filepath.Join(root, "target.json")
	if err := authority.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatal(err)
	}
	destinationMapPath := filepath.Join(root, "destinations.json")
	writeCanonicalRootSetMap(t, destinationMapPath, destinations)
	sourceBefore, err := os.ReadFile(filepath.Join(source, "authority.db"))
	if err != nil {
		t.Fatal(err)
	}
	sourceSHA := sha256.Sum256(sourceBefore)
	args := []string{
		"server", "migration-authority-root-set", "prepare",
		"--config=", "--source", source, "--target-manifest", targetPath,
		"--destination-dirs", destinationMapPath, "--quarantine", filepath.Join(root, "quarantine"),
	}
	run := func(waitForPartial bool) ([]byte, []byte, *os.ProcessState, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		command := exec.CommandContext(ctx, binary, args...)
		var stdout, stderr bytes.Buffer
		command.Stdout, command.Stderr = &stdout, &stderr
		if err := command.Start(); err != nil {
			return nil, nil, nil, err
		}
		if waitForPartial {
			deadline := time.Now().Add(45 * time.Second)
			for {
				count, countErr := publishedRootSetDirectories(filepath.Join(root, "destinations"), destinations)
				if countErr != nil && !errors.Is(countErr, os.ErrNotExist) {
					_ = command.Process.Kill()
					_ = command.Wait()
					return stdout.Bytes(), stderr.Bytes(), command.ProcessState, countErr
				}
				if count > 0 {
					if killErr := command.Process.Signal(syscall.SIGKILL); killErr != nil {
						_ = command.Wait()
						return stdout.Bytes(), stderr.Bytes(), command.ProcessState, killErr
					}
					break
				}
				if time.Now().After(deadline) {
					_ = command.Process.Kill()
					_ = command.Wait()
					return stdout.Bytes(), stderr.Bytes(), command.ProcessState, errors.New("product root-set prepare did not publish a destination before the deadline")
				}
				runtime.Gosched()
			}
		}
		waitErr := command.Wait()
		if ctx.Err() != nil {
			waitErr = ctx.Err()
		}
		return stdout.Bytes(), stderr.Bytes(), command.ProcessState, waitErr
	}

	stdout, stderr, state, err := run(true)
	if err == nil {
		t.Fatalf("product prepare completed before the injected SIGKILL: stdout=%s stderr=%s", stdout, stderr)
	}
	var killExit *exec.ExitError
	if !errors.As(err, &killExit) {
		t.Fatalf("product prepare wait did not return ExitError: state=%v err=%v stdout=%s stderr=%s", state, err, stdout, stderr)
	}
	waitStatus, ok := killExit.Sys().(syscall.WaitStatus)
	if !ok || !waitStatus.Signaled() || waitStatus.Signal() != syscall.SIGKILL {
		t.Fatalf("product prepare did not exit through SIGKILL: status=%v err=%v stdout=%s stderr=%s", waitStatus, err, stdout, stderr)
	}
	partial, err := publishedRootSetDirectories(filepath.Join(root, "destinations"), destinations)
	if err != nil {
		t.Fatal(err)
	}
	if partial < 1 || partial >= memberCount {
		t.Fatalf("SIGKILL window published %d/%d roots", partial, memberCount)
	}
	sourceAfter, err := os.ReadFile(filepath.Join(source, "authority.db"))
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(sourceAfter) != sourceSHA {
		t.Fatal("SIGKILLed root-set prepare changed the stopped source database")
	}
	first := firstPublishedRootSetDirectory(t, filepath.Join(root, "destinations"), destinations)
	firstMigration, err := os.ReadFile(filepath.Join(first, "authority-migration.json"))
	if err != nil {
		t.Fatal(err)
	}

	stdout, stderr, state, err = run(false)
	if err != nil {
		t.Fatalf("resumed product prepare failed: %v\nstate=%v\nstdout=%s\nstderr=%s", err, state, stdout, stderr)
	}
	if state == nil || !state.Success() {
		t.Fatalf("resumed product prepare was not successful: state=%v stderr=%s", state, stderr)
	}
	authorityManifest, err := authority.LoadAuthorityMigrationManifest(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.ValidateHashiCorpAuthorityRootSet(target, authorityManifest, destinations); err != nil {
		t.Fatalf("resumed product root set is invalid: %v", err)
	}
	if got, readErr := os.ReadFile(filepath.Join(first, "authority-migration.json")); readErr != nil || !bytes.Equal(got, firstMigration) {
		t.Fatalf("resume rewrote an adopted root: err=%v equal=%t", readErr, bytes.Equal(got, firstMigration))
	}
	entries, err := os.ReadDir(filepath.Join(root, "destinations"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), ".compactfs-authority-root-") {
			t.Fatalf("staging residue remains after successful resume: %s", entry.Name())
		}
	}
	for id, destination := range destinations {
		for _, name := range []string{"authority.db", "authority-engine.json"} {
			if _, statErr := os.Stat(filepath.Join(destination, name)); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("member %s contains %s after prepare: %v", id, name, statErr)
			}
		}
	}
	t.Logf("SIGKILLed product root-set prepare after %d/%d roots; exact retry resumed all %d; source unchanged", partial, memberCount, memberCount)
}

func publishedRootSetDirectories(parent string, destinations map[string]string) (int, error) {
	count := 0
	for id := range destinations {
		info, err := os.Lstat(filepath.Join(parent, id))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			count++
		}
	}
	return count, nil
}

func firstPublishedRootSetDirectory(t *testing.T, parent string, destinations map[string]string) string {
	t.Helper()
	for id := range destinations {
		path := filepath.Join(parent, id)
		if info, err := os.Lstat(path); err == nil && info.IsDir() {
			return path
		}
	}
	t.Fatal("no published root-set destination")
	return ""
}
