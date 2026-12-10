//go:build linux

package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

const metaAuthoritySetInterruptEnv = "COMPACTFS_MIGRATION_AUTHORITY_SET_INTERRUPT"

// TestMetaMigrationAuthoritySetPrepareInterruptProcess kills the real product
// multi-member migration-set prepare while it is copying one member into the
// deterministic staging directory. The already prepared first member must be
// adoptable, the interrupted member must retain only its staging residue, and
// the untouched third member must remain absent. A blind set retry must fail
// closed; the product recover-staging action archives only that residue, after
// which the same set prepare adopts the first member and publishes the other
// two. A set rollback then moves every destination exactly once, and a repeated
// set rollback adopts the quarantines without moving bytes again.
//
// The three sources are real Authority databases with distinct NodeIDs and one
// shared stable empty cut. This exercises the set executor and product process
// boundary, not a three-member Raft cluster quiesce or a HashiCorp target.
func TestMetaMigrationAuthoritySetPrepareInterruptProcess(t *testing.T) {
	if os.Getenv(metaAuthoritySetInterruptEnv) != "1" {
		t.Skip("set COMPACTFS_MIGRATION_AUTHORITY_SET_INTERRUPT=1 for the real migration-set interruption gate")
	}
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	var err error
	binary, err = filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(binary)
	if err != nil {
		t.Fatalf("stat product binary: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	sourceWorkRoot := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_SET_INTERRUPT_WORK_ROOT")
	if sourceWorkRoot == "" {
		sourceWorkRoot = "/srv/compactfs-xfs/disk4"
	}
	destinationWorkRoot := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_SET_INTERRUPT_DESTINATION_WORK_ROOT")
	if destinationWorkRoot == "" {
		destinationWorkRoot = "/srv/compactfs-xfs/disk2"
	}
	for _, workRoot := range []string{sourceWorkRoot, destinationWorkRoot} {
		if err := os.MkdirAll(workRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		resolved, err := filepath.EvalSymlinks(workRoot)
		owned := workRoot == "/srv/compactfs-xfs/disk2" || workRoot == "/srv/compactfs-xfs/disk4" ||
			strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk2/") || strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk4/")
		if err != nil || resolved != workRoot || !owned {
			t.Fatalf("work root must be a symlink-free disk2/disk4 descendant: %s %v", workRoot, err)
		}
	}
	root, err := os.MkdirTemp(sourceWorkRoot, "compactfs-migration-set-source-")
	if err != nil {
		t.Fatal(err)
	}
	destinationRoot, err := os.MkdirTemp(destinationWorkRoot, "compactfs-migration-set-destination-")
	if err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_SET_INTERRUPT_KEEP") == "1"
	t.Cleanup(func() {
		if t.Failed() || keep {
			t.Logf("retained migration-set interruption artifacts: source=%s destination=%s", root, destinationRoot)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove migration-set source artifacts: %v", err)
		}
		if err := os.RemoveAll(destinationRoot); err != nil {
			t.Errorf("remove migration-set destination artifacts: %v", err)
		}
	})
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	set := clusterauthority.AuthorityMigrationSet{
		Format:        "compactfs-authority-migration-set",
		FormatVersion: 1,
		Destination:   clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1},
	}
	manifests := make([]clusterauthority.AuthorityMigrationManifest, 0, 3)
	for index := 0; index < 3; index++ {
		id := fmt.Sprintf("meta-%d", index+1)
		source := filepath.Join(root, "source", id, "authority")
		a, err := clusterauthority.Open(clusterauthority.Config{
			Directory: source, ClusterID: "migration-set-process", NodeID: "node-" + id,
			PeerNodeID: "peer-" + id, Incarnation: "migration-set-process-incarnation", Epoch: 13, Role: clusterauthority.Leader,
			Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1, Weighted: true,
		})
		if err != nil {
			t.Fatalf("open source %s: %v", id, err)
		}
		if err := a.Close(); err != nil {
			t.Fatalf("close source %s: %v", id, err)
		}
		manifest, err := clusterauthority.PlanAuthorityMigrationTo(source, clusterauthority.EngineHashiCorpRaft, time.Now().UTC())
		if err != nil {
			t.Fatalf("plan source %s: %v", id, err)
		}
		manifests = append(manifests, manifest)
		set.Members = append(set.Members, clusterauthority.AuthorityMigrationSetMember{
			ID: id, Source: source,
			Destination: filepath.Join(destinationRoot, "destination", id, "authority"),
			Quarantine:  filepath.Join(destinationRoot, "quarantine", id),
		})
	}

	secondDB := filepath.Join(set.Members[1].Source, "authority.db")
	filler := bytes.Repeat([]byte{0x6b}, 128<<20)
	db, err := bolt.Open(secondDB, 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatalf("open second source for filler: %v", err)
	}
	updateErr := db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte("migration-set-fixture-filler"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("payload"), filler)
	})
	syncErr := db.Sync()
	closeErr := db.Close()
	if err := errors.Join(updateErr, syncErr, closeErr); err != nil {
		t.Fatalf("inflate second source: %v", err)
	}
	if info, err := os.Stat(secondDB); err != nil || info.Size() < 96<<20 {
		t.Fatalf("second source was not inflated: %v %v", info, err)
	}
	sourceSHAs := make([]string, len(set.Members))
	for index, member := range set.Members {
		digest, err := fileSHA256(filepath.Join(member.Source, "authority.db"))
		if err != nil {
			t.Fatalf("hash source %s: %v", member.ID, err)
		}
		sourceSHAs[index] = hex.EncodeToString(digest[:])
	}
	setRaw, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	setPath := filepath.Join(root, "migration-set.json")
	if err := os.WriteFile(setPath, setRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	commandCtx, commandCancel := context.WithTimeout(ctx, 60*time.Second)
	defer commandCancel()
	command := exec.CommandContext(commandCtx, binary, "server", "migration-authority-set", "prepare", "-c", emptyConfig, "--set", setPath)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Start(); err != nil {
		t.Fatalf("start migration-set prepare: %v", err)
	}
	stage := set.Members[1].Destination + ".compactfs-migration-" + manifests[1].MigrationID
	killed := false
	var killedBytes int64
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var copied int64
		_ = filepath.WalkDir(stage, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() {
				return nil
			}
			if info, err := entry.Info(); err == nil {
				copied += info.Size()
			}
			return nil
		})
		if copied >= 1<<20 {
			if err := command.Process.Kill(); err != nil {
				t.Fatalf("kill migration-set prepare: %v", err)
			}
			killedBytes = copied
			killed = true
			break
		}
		if _, err := os.Lstat(set.Members[1].Destination); err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitErr := command.Wait()
	if !killed {
		t.Fatalf("migration-set prepare was not interrupted; wait=%v stdout=%q stderr=%q", waitErr, stdout.String(), stderr.String())
	}
	if waitErr == nil {
		t.Fatal("killed migration-set prepare unexpectedly exited successfully")
	}
	secondInfo, err := os.Stat(secondDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("migration-set prepare killed after %d of %d second-member bytes", killedBytes, secondInfo.Size())
	if _, err := os.Lstat(set.Members[0].Destination); err != nil {
		t.Fatalf("first member was not published before interruption: %v", err)
	}
	if _, err := os.Lstat(set.Members[1].Destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("interrupted member destination exists: %v", err)
	}
	if _, err := os.Lstat(set.Members[2].Destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("untouched third member destination exists: %v", err)
	}
	stageInfo, err := os.Stat(stage)
	if err != nil || !stageInfo.IsDir() {
		t.Fatalf("interrupted staging directory: %v %v", stageInfo, err)
	}
	stagedBefore := directoryBytes(t, stage)
	for index, member := range set.Members {
		if digest, err := fileSHA256(filepath.Join(member.Source, "authority.db")); err != nil || hex.EncodeToString(digest[:]) != sourceSHAs[index] {
			t.Fatalf("source %s changed during interrupted prepare: %v", member.ID, err)
		}
	}

	blind := exec.CommandContext(ctx, binary, "server", "migration-authority-set", "prepare", "-c", emptyConfig, "--set", setPath)
	blind.Dir = root
	blind.Env = metaRestartEnvironment(os.Environ(), temp)
	blindOutput, blindErr := blind.CombinedOutput()
	if blindErr == nil {
		t.Fatalf("blind set retry unexpectedly succeeded: %q", blindOutput)
	}
	if stagedAfter := directoryBytes(t, stage); stagedAfter != stagedBefore {
		t.Fatalf("blind set retry changed staging bytes: %d -> %d", stagedBefore, stagedAfter)
	}
	if _, err := os.Lstat(set.Members[1].Destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("blind set retry published the interrupted member: %v", err)
	}

	archive := stage + ".interrupted-process"
	recover := exec.CommandContext(ctx, binary, "server", "migration-authority", "recover-staging", "-c", emptyConfig,
		"--source", set.Members[1].Source, "--destination", set.Members[1].Destination,
		"--destination-engine", string(clusterauthority.EngineHashiCorpRaft),
		"--destination-version", fmt.Sprint(clusterauthority.EngineVersionV1),
		"--staging-quarantine", archive)
	recover.Dir = root
	recover.Env = metaRestartEnvironment(os.Environ(), temp)
	if recoverOutput, err := recover.CombinedOutput(); err != nil {
		t.Fatalf("recover-staging: %v output=%q", err, recoverOutput)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recover-staging left the staging path: %v", err)
	}
	if info, err := os.Stat(archive); err != nil || !info.IsDir() {
		t.Fatalf("recover-staging archive: %v %v", info, err)
	}
	if archiveBytes := directoryBytes(t, archive); archiveBytes != stagedBefore {
		t.Fatalf("recover-staging changed residue bytes: %d -> %d", stagedBefore, archiveBytes)
	}
	t.Logf("migration-set staging archive preserved %d bytes at %s", stagedBefore, archive)

	resume := exec.CommandContext(ctx, binary, "server", "migration-authority-set", "prepare", "-c", emptyConfig, "--set", setPath)
	resume.Dir = root
	resume.Env = metaRestartEnvironment(os.Environ(), temp)
	resumeOutput, err := resume.Output()
	if err != nil {
		t.Fatalf("resumed set prepare: %v", err)
	}
	var prepared clusterauthority.AuthorityMigrationSetResult
	if err := json.Unmarshal(resumeOutput, &prepared); err != nil {
		t.Fatalf("decode resumed set prepare: %v output=%q", err, resumeOutput)
	}
	actions := make(map[string]string, len(prepared.Members))
	for _, member := range prepared.Members {
		actions[member.ID] = member.Action
	}
	if actions["meta-1"] != "adopted" || actions["meta-2"] != "prepared" || actions["meta-3"] != "prepared" {
		t.Fatalf("unexpected resumed set actions: %+v", actions)
	}
	for _, member := range prepared.Members {
		if _, err := os.Stat(filepath.Join(member.Destination, "authority.db")); err != nil {
			t.Fatalf("member %s published database: %v", member.ID, err)
		}
	}

	rollback := exec.CommandContext(ctx, binary, "server", "migration-authority-set", "rollback", "-c", emptyConfig, "--set", setPath)
	rollback.Dir = root
	rollback.Env = metaRestartEnvironment(os.Environ(), temp)
	rollbackOutput, err := rollback.Output()
	if err != nil {
		t.Fatalf("set rollback: %v", err)
	}
	var rolledBack clusterauthority.AuthorityMigrationSetResult
	if err := json.Unmarshal(rollbackOutput, &rolledBack); err != nil {
		t.Fatalf("decode set rollback: %v output=%q", err, rollbackOutput)
	}
	quarantineBytes := make(map[string]int64, len(rolledBack.Members))
	for _, member := range rolledBack.Members {
		if member.Action != "rolled-back" {
			t.Fatalf("member %s rollback action=%q", member.ID, member.Action)
		}
		if _, err := os.Lstat(member.Destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("member %s destination survived rollback: %v", member.ID, err)
		}
		quarantineBytes[member.ID] = directoryBytes(t, member.Quarantine)
	}
	repeat := exec.CommandContext(ctx, binary, "server", "migration-authority-set", "rollback", "-c", emptyConfig, "--set", setPath)
	repeat.Dir = root
	repeat.Env = metaRestartEnvironment(os.Environ(), temp)
	repeatOutput, err := repeat.Output()
	if err != nil {
		t.Fatalf("repeated set rollback: %v", err)
	}
	var repeated clusterauthority.AuthorityMigrationSetResult
	if err := json.Unmarshal(repeatOutput, &repeated); err != nil {
		t.Fatalf("decode repeated set rollback: %v output=%q", err, repeatOutput)
	}
	for _, member := range repeated.Members {
		if member.Action != "already-quarantined" {
			t.Fatalf("member %s repeated rollback action=%q", member.ID, member.Action)
		}
		if got := directoryBytes(t, member.Quarantine); got != quarantineBytes[member.ID] {
			t.Fatalf("member %s repeated rollback changed quarantine bytes: %d -> %d", member.ID, quarantineBytes[member.ID], got)
		}
	}
	for index, member := range set.Members {
		if digest, err := fileSHA256(filepath.Join(member.Source, "authority.db")); err != nil || hex.EncodeToString(digest[:]) != sourceSHAs[index] {
			t.Fatalf("source %s changed across migration-set lifecycle: %v", member.ID, err)
		}
	}
}

func directoryBytes(t *testing.T, root string) int64 {
	t.Helper()
	var total int64
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("measure directory %s: %v", root, err)
	}
	return total
}
