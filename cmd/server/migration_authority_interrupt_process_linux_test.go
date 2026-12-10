//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

const metaAuthorityInterruptEnv = "COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT"

// TestMetaMigrationAuthorityPrepareInterruptProcess kills the real product
// prepare process while it is copying a large source authority database into
// the deterministic migration staging directory. The on-disk state must be
// exactly the pre-publish shape: the source is unchanged, the destination does
// not exist, and the staging directory contains only the copied temporary
// database rather than a published authority.db or manifest.
//
// A blind retry must fail closed without consuming that staging directory.
// The product `migration-authority recover-staging` action must then preserve
// the incomplete residue under an explicit absent path without publishing the
// destination; a repeated recovery must fail without changing the archive.
// After that, the same prepare command must complete, validate the destination
// and roll it back with the exact manifest digest. The test also repeats the
// rollback to prove that an already-quarantined destination is not moved twice.
//
// This is a same-host real-process failure injection. It does not start a
// HashiCorp target, cannot interrupt the single atomic rollback rename and is
// not cross-host, power-loss or formal performance evidence.
func TestMetaMigrationAuthorityPrepareInterruptProcess(t *testing.T) {
	if os.Getenv(metaAuthorityInterruptEnv) != "1" {
		t.Skip("set COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT=1 for the real prepare interruption gate")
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
	if err != nil {
		t.Fatalf("stat product binary: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	sourceWorkRoot := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT_WORK_ROOT")
	if sourceWorkRoot == "" {
		sourceWorkRoot = "/srv/compactfs-xfs/disk4"
	}
	destinationWorkRoot := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT_DESTINATION_WORK_ROOT")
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
	root, err := os.MkdirTemp(sourceWorkRoot, "compactfs-migration-authority-source-")
	if err != nil {
		t.Fatal(err)
	}
	destinationRoot, err := os.MkdirTemp(destinationWorkRoot, "compactfs-migration-authority-destination-")
	if err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT_KEEP") == "1"
	t.Cleanup(func() {
		if t.Failed() || keep {
			t.Logf("retained migration interruption artifacts: source=%s destination=%s", root, destinationRoot)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove migration interruption artifacts: %v", err)
		}
		if err := os.RemoveAll(destinationRoot); err != nil {
			t.Errorf("remove migration interruption destination artifacts: %v", err)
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

	source := filepath.Join(root, "source")
	destination := filepath.Join(destinationRoot, "destination")
	quarantine := filepath.Join(destinationRoot, "quarantine")
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: source, ClusterID: "migration-interrupt-cluster", NodeID: "source",
		PeerNodeID: "peer-source", Incarnation: "interrupt-incarnation", Epoch: 11, Role: clusterauthority.Leader,
	})
	if err != nil {
		t.Fatalf("open source authority: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("close source authority: %v", err)
	}
	manifest, err := clusterauthority.PlanAuthorityMigrationTo(source, clusterauthority.EngineHashiCorpRaft, time.Now().UTC())
	if err != nil {
		t.Fatalf("plan authority migration: %v", err)
	}
	sourceDB := filepath.Join(source, "authority.db")
	// The filler bucket is not part of the Authority state machine. It only
	// makes the copied regular file large enough for a real SIGKILL to land
	// between the staging mkdir and the database rename. The copy is a whole
	// file copy, so the extra bytes do not alter the source status, manifest
	// cut or prepared-database stamp that the executor validates.
	filler := bytes.Repeat([]byte{0x5a}, 96<<20)
	db, err := bolt.Open(sourceDB, 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatalf("open source database for filler: %v", err)
	}
	updateErr := db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte("interrupt-fixture-filler"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("payload"), filler)
	})
	syncErr := db.Sync()
	closeErr := db.Close()
	if err := errors.Join(updateErr, syncErr, closeErr); err != nil {
		t.Fatalf("inflate source database: %v", err)
	}
	sourceInfo, err := os.Stat(sourceDB)
	if err != nil {
		t.Fatal(err)
	}
	if sourceInfo.Size() < 64<<20 {
		t.Fatalf("source database was not inflated for interruption: %d bytes", sourceInfo.Size())
	}
	beforeSHA, err := fileSHA256(sourceDB)
	if err != nil {
		t.Fatal(err)
	}
	stage := destination + ".compactfs-migration-" + manifest.MigrationID

	prepareArgs := []string{
		"server", "migration-authority", "prepare", "-c", emptyConfig,
		"--source", source, "--destination", destination,
		"--destination-engine", string(clusterauthority.EngineHashiCorpRaft),
		"--destination-version", fmt.Sprint(clusterauthority.EngineVersionV1),
	}
	commandCtx, commandCancel := context.WithTimeout(ctx, 45*time.Second)
	command := exec.CommandContext(commandCtx, binary, prepareArgs...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Start(); err != nil {
		commandCancel()
		t.Fatalf("start prepare process: %v", err)
	}
	exited := false
	defer func() {
		if !exited {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
		commandCancel()
	}()

	deadline := time.Now().Add(30 * time.Second)
	var copied int64
	for {
		if info, statErr := os.Stat(destination); statErr == nil && info.IsDir() {
			t.Fatalf("prepare published the destination before the injected kill: %s", destination)
		}
		entries, readErr := os.ReadDir(stage)
		if readErr == nil {
			for _, entry := range entries {
				if !strings.HasPrefix(entry.Name(), ".authority-db-migration-") {
					continue
				}
				info, statErr := entry.Info()
				if statErr == nil && info.Size() >= 1<<20 {
					copied = info.Size()
					if err := command.Process.Signal(syscall.SIGKILL); err != nil {
						t.Fatalf("SIGKILL prepare process: %v", err)
					}
					goto killed
				}
			}
		} else if !errors.Is(readErr, os.ErrNotExist) {
			t.Fatalf("inspect migration staging directory: %v", readErr)
		}
		if time.Now().After(deadline) {
			t.Fatalf("prepare did not expose a partial staging copy within the deadline; stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
killed:
	err = command.Wait()
	exited = true
	if err == nil {
		t.Fatalf("SIGKILLed prepare reported success: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("prepare wait returned %T %v", err, err)
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("prepare exit was not SIGKILL: %+v %v", status, err)
	}
	t.Logf("prepare SIGKILL observed after %d bytes of staged copy; stage=%s stdout=%q stderr=%q", copied, stage, stdout.String(), stderr.String())

	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SIGKILLed prepare published destination: %v", err)
	}
	afterSHA, err := fileSHA256(sourceDB)
	if err != nil {
		t.Fatal(err)
	}
	if afterSHA != beforeSHA {
		t.Fatalf("SIGKILLed prepare changed source database: before=%x after=%x", beforeSHA, afterSHA)
	}
	stageBefore := migrationInterruptTree(t, stage)
	if stageBefore.manifest || stageBefore.identity || stageBefore.authorityDB {
		t.Fatalf("incomplete staging directory contains a publishable file: %s", stageBefore.describe())
	}
	if stageBefore.temporary == 0 && stageBefore.files == 0 {
		t.Fatalf("incomplete staging directory has no copied residue: %s", stageBefore.describe())
	}

	_, retryStderr, retryErr := runMetaRestartCLIExpectFailure(t, ctx, root, temp, "prepare-retry-after-kill", binary, prepareArgs...)
	if retryErr == nil {
		t.Fatal("prepare retried against incomplete staging without failing closed")
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed retry published destination: %v", err)
	}
	stageAfter := migrationInterruptTree(t, stage)
	if stageAfter.digest != stageBefore.digest {
		t.Fatalf("failed retry changed incomplete staging: before=%s after=%s stderr=%s", stageBefore.describe(), stageAfter.describe(), retryStderr)
	}
	if got, err := fileSHA256(sourceDB); err != nil || got != beforeSHA {
		t.Fatalf("failed retry changed source database: before=%x after=%x err=%v", beforeSHA, got, err)
	}

	// The product recovery action preserves the incomplete staging directory
	// under an explicit, previously absent name. It never deletes the residue or
	// publishes the destination.
	archive := stage + ".interrupted-" + time.Now().UTC().Format("20060102T150405.000000000Z")
	recoveryResult := runMetaRestartCLI(t, ctx, root, temp, "recover-incomplete-staging", binary,
		"server", "migration-authority", "recover-staging", "-c", emptyConfig,
		"--source", source, "--destination", destination,
		"--destination-engine", string(clusterauthority.EngineHashiCorpRaft),
		"--destination-version", fmt.Sprint(clusterauthority.EngineVersionV1),
		"--staging-quarantine", archive)
	var recovered migrationAuthorityResult
	if err := json.Unmarshal(bytes.TrimSpace(recoveryResult.stdout), &recovered); err != nil {
		t.Fatalf("decode recover-staging result %q: %v", recoveryResult.stdout, err)
	}
	if recovered.Action != "recover-staging" || !recovered.StagingRecovered ||
		recovered.StagingQuarantine != archive || recovered.MigrationID != manifest.MigrationID ||
		recovered.ManifestSHA256 == "" {
		t.Fatalf("unexpected recover-staging result: %+v", recovered)
	}
	if _, err := os.Lstat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recover-staging retained the staging path: %v", err)
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recover-staging published destination: %v", err)
	}
	archived := migrationInterruptTree(t, archive)
	if archived.digest != stageBefore.digest {
		t.Fatalf("recover-staging changed residue bytes: before=%s archived=%s", stageBefore.describe(), archived.describe())
	}
	if got, err := fileSHA256(sourceDB); err != nil || got != beforeSHA {
		t.Fatalf("recover-staging changed source database: before=%x after=%x err=%v", beforeSHA, got, err)
	}
	if _, stderr, err := runMetaRestartCLIExpectFailure(t, ctx, root, temp, "recover-incomplete-staging-repeat", binary,
		"server", "migration-authority", "recover-staging", "-c", emptyConfig,
		"--source", source, "--destination", destination,
		"--destination-engine", string(clusterauthority.EngineHashiCorpRaft),
		"--destination-version", fmt.Sprint(clusterauthority.EngineVersionV1),
		"--staging-quarantine", archive); err == nil {
		t.Fatalf("repeated recover-staging succeeded: %s", stderr)
	}
	archiveAfterRepeat := migrationInterruptTree(t, archive)
	if archiveAfterRepeat.digest != archived.digest {
		t.Fatalf("repeated recover-staging changed archived residue: before=%s after=%s", archived.describe(), archiveAfterRepeat.describe())
	}

	result := runMetaRestartCLI(t, ctx, root, temp, "prepare-after-interrupt-archive", binary, prepareArgs...)
	var prepared migrationAuthorityResult
	if err := json.Unmarshal(bytes.TrimSpace(result.stdout), &prepared); err != nil {
		t.Fatalf("decode prepare result %q: %v", result.stdout, err)
	}
	if prepared.Action != "prepare" || prepared.Mode != "authority-directory-staging" || prepared.WALConverted ||
		prepared.Manifest.MigrationID != manifest.MigrationID || prepared.MigrationID != manifest.MigrationID {
		t.Fatalf("unexpected prepare result after archive: %+v", prepared)
	}
	wantDigest, err := migrationManifestSHA256ForCLI(prepared.Manifest)
	if err != nil || prepared.ManifestSHA256 != wantDigest {
		t.Fatalf("prepare digest=%q computed=%q err=%v", prepared.ManifestSHA256, wantDigest, err)
	}
	if _, err := os.Stat(filepath.Join(destination, "authority.db")); err != nil {
		t.Fatalf("published destination database: %v", err)
	}
	if _, err := os.Stat(filepath.Join(destination, "authority-migration.json")); err != nil {
		t.Fatalf("published destination manifest: %v", err)
	}
	validated, err := clusterauthority.ValidatePreparedAuthorityMigration(source, destination, clusterauthority.EngineHashiCorpRaft)
	if err != nil {
		t.Fatalf("validate prepared destination after interruption: %v", err)
	}
	if validated.MigrationID != manifest.MigrationID || validated.SourceDigest != manifest.SourceDigest {
		t.Fatalf("validated manifest drifted: want=%+v got=%+v", manifest, validated)
	}
	if _, err := os.Stat(filepath.Join(archive, "authority.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("archived incomplete staging unexpectedly gained authority.db: %v", err)
	}

	rollbackResult := runMetaRestartCLI(t, ctx, root, temp, "rollback-after-interrupt", binary,
		"server", "migration-authority", "rollback", "-c", emptyConfig,
		"--destination", destination, "--quarantine", quarantine)
	var rolled migrationAuthorityResult
	if err := json.Unmarshal(bytes.TrimSpace(rollbackResult.stdout), &rolled); err != nil {
		t.Fatalf("decode rollback result %q: %v", rollbackResult.stdout, err)
	}
	if rolled.Action != "rollback" || !rolled.Quarantined || rolled.MigrationID != manifest.MigrationID ||
		rolled.ManifestSHA256 != prepared.ManifestSHA256 {
		t.Fatalf("unexpected rollback result: %+v", rolled)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination remains after rollback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, "authority.db")); err != nil {
		t.Fatalf("quarantine lost prepared database: %v", err)
	}
	quarantineBefore := migrationInterruptTree(t, quarantine)
	if _, stderr, err := runMetaRestartCLIExpectFailure(t, ctx, root, temp, "rollback-repeat-after-interrupt", binary,
		"server", "migration-authority", "rollback", "-c", emptyConfig,
		"--destination", destination, "--quarantine", quarantine); err == nil {
		t.Fatalf("repeated rollback succeeded: %s", stderr)
	}
	quarantineAfter := migrationInterruptTree(t, quarantine)
	if quarantineAfter.digest != quarantineBefore.digest {
		t.Fatalf("repeated rollback changed quarantine: before=%s after=%s", quarantineBefore.describe(), quarantineAfter.describe())
	}
	if got, err := fileSHA256(sourceDB); err != nil || got != beforeSHA {
		t.Fatalf("rollback changed source database: before=%x after=%x err=%v", beforeSHA, got, err)
	}
	t.Logf("prepare interruption recovery PASS source_bytes=%d manifest=%s staged_bytes=%d archived=%s quarantine=%s",
		sourceInfo.Size(), manifest.MigrationID, copied, filepath.Base(archive), quarantine)
}

type migrationInterruptTreeEvidence struct {
	digest      string
	files       int
	temporary   int
	manifest    bool
	identity    bool
	authorityDB bool
	names       []string
}

func (e migrationInterruptTreeEvidence) describe() string {
	return fmt.Sprintf("digest=%s files=%d temporary=%d manifest=%t identity=%t authority_db=%t names=%v",
		e.digest, e.files, e.temporary, e.manifest, e.identity, e.authorityDB, e.names)
}

func migrationInterruptTree(t *testing.T, root string) migrationInterruptTreeEvidence {
	t.Helper()
	var entries []string
	files := 0
	temporary := 0
	manifest := false
	identity := false
	authorityDB := false
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == root {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		entries = append(entries, rel)
		files++
		base := filepath.Base(path)
		if strings.HasPrefix(base, ".authority-db-migration-") {
			temporary++
		}
		switch rel {
		case "authority.db":
			authorityDB = true
		case "authority-migration.json":
			manifest = true
		case "authority-engine.json":
			identity = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	sort.Strings(entries)
	sum := sha256.New()
	for _, rel := range entries {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		fmt.Fprintf(sum, "%s\x00%d\x00", rel, len(raw))
		sum.Write(raw)
	}
	return migrationInterruptTreeEvidence{
		digest: hex.EncodeToString(sum.Sum(nil)), files: files, temporary: temporary,
		manifest: manifest, identity: identity, authorityDB: authorityDB, names: entries,
	}
}
