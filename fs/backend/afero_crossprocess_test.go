//go:build linux || darwin || freebsd || netbsd || openbsd

package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/afero"
)

const (
	aferoCrossStateEnv   = "CPFS_AFERO_CROSS_STATE"
	aferoCrossIDEnv      = "CPFS_AFERO_CROSS_ID"
	aferoCrossRootEnv    = "CPFS_AFERO_CROSS_ROOT"
	aferoCrossPayloadEnv = "CPFS_AFERO_CROSS_PAYLOAD"
	aferoCrossReadyEnv   = "CPFS_AFERO_CROSS_READY"
	aferoCrossPeerEnv    = "CPFS_AFERO_CROSS_PEER"
	aferoCrossStatEnv    = "CPFS_AFERO_CROSS_STAT"
	aferoCrossPeerStatEn = "CPFS_AFERO_CROSS_PEER_STAT"
)

// aferoBarrierFS delays the first Stat of the target object until both
// processes have finished writing their private temporary files. That makes
// the cross-process check-then-rename window deterministic instead of relying
// on a random scheduler interleaving.
type aferoBarrierFS struct {
	afero.Fs
	target     string
	ready      string
	peer       string
	stat       string
	peerStat   string
	readyOnce  sync.Once
	resultOnce sync.Once
}

func (f *aferoBarrierFS) Stat(name string) (os.FileInfo, error) {
	if filepath.Clean(name) == filepath.Clean(f.target) {
		f.readyOnce.Do(func() { aferoBarrierWait(f.ready, f.peer) })
		info, err := f.Fs.Stat(name)
		if errors.Is(err, os.ErrNotExist) {
			// Both processes must retain their own NotFound observation before
			// either one may publish, otherwise the loser could re-check
			// after the winner renamed and fail with ErrExists.
			f.resultOnce.Do(func() { aferoBarrierWait(f.stat, f.peerStat) })
		}
		return info, err
	}
	return f.Fs.Stat(name)
}

func aferoBarrierWait(ready, peer string) {
	_ = os.WriteFile(ready, []byte("ready"), 0600)
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, err := os.Stat(peer); err == nil {
			return
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAferoCrossProcessHelper is the child entry point for the cross-process
// publication negative control. It is skipped outside the parent test.
func TestAferoCrossProcessHelper(t *testing.T) {
	if os.Getenv(aferoCrossStateEnv) == "" {
		t.Skip("afero cross-process helper")
	}
	root := os.Getenv(aferoCrossRootEnv)
	id := os.Getenv(aferoCrossIDEnv)
	payload := os.Getenv(aferoCrossPayloadEnv)
	ready := os.Getenv(aferoCrossReadyEnv)
	peer := os.Getenv(aferoCrossPeerEnv)
	stat := os.Getenv(aferoCrossStatEnv)
	peerStat := os.Getenv(aferoCrossPeerStatEn)
	if root == "" || id == "" || payload == "" || ready == "" || peer == "" || stat == "" || peerStat == "" {
		t.Fatal("afero cross-process helper environment is incomplete")
	}
	fs := &aferoBarrierFS{
		Fs:       afero.NewOsFs(),
		target:   filepath.Join(root, "obj"),
		ready:    ready,
		peer:     peer,
		stat:     stat,
		peerStat: peerStat,
	}
	backend, err := NewAfero(fs, root)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := backend.PutImmutable(ctx, "obj", strings.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("process %s PutImmutable: %v", id, err)
	}
}

// TestAferoImmutablePublicationIsNotCrossProcessAtomic proves that one Afero
// instance per process cannot provide create-if-absent semantics: both writers
// publish successfully while only one payload survives.
func TestAferoImmutablePublicationIsNotCrossProcessAtomic(t *testing.T) {
	if os.Getenv("CPFS_SKIP_AFERO_CROSSPROCESS") != "" {
		t.Skip("afero cross-process negative control disabled by environment")
	}
	root := t.TempDir()
	state := t.TempDir()
	payloads := map[string]string{"a": "payload-from-process-a", "b": "payload-from-process-b"}
	commands := map[string]*exec.Cmd{}
	outputs := map[string]*bytes.Buffer{}
	for _, id := range []string{"a", "b"} {
		peer := "b"
		if id == "b" {
			peer = "a"
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestAferoCrossProcessHelper$", "-test.count=1")
		cmd.Env = append(os.Environ(),
			aferoCrossStateEnv+"="+state,
			aferoCrossRootEnv+"="+root,
			aferoCrossIDEnv+"="+id,
			aferoCrossPayloadEnv+"="+payloads[id],
			aferoCrossReadyEnv+"="+filepath.Join(state, "ready-"+id),
			aferoCrossPeerEnv+"="+filepath.Join(state, "ready-"+peer),
			aferoCrossStatEnv+"="+filepath.Join(state, "stat-"+id),
			aferoCrossPeerStatEn+"="+filepath.Join(state, "stat-"+peer),
		)
		var output bytes.Buffer
		cmd.Stdout = &output
		cmd.Stderr = &output
		outputs[id] = &output
		if err := cmd.Start(); err != nil {
			t.Fatalf("start afero writer %s: %v", id, err)
		}
		commands[id] = cmd
	}
	for _, id := range []string{"a", "b"} {
		if err := commands[id].Wait(); err != nil {
			t.Fatalf("afero writer %s did not report success: %v\n%s", id, err, outputs[id].String())
		}
	}
	raw, err := os.ReadFile(filepath.Join(root, "obj"))
	if err != nil {
		t.Fatalf("read cross-process published object: %v", err)
	}
	got := string(raw)
	if got != payloads["a"] && got != payloads["b"] {
		t.Fatalf("published object is neither writer payload: %q", got)
	}
	var loser string
	for id, payload := range payloads {
		if payload != got {
			loser = id
		}
	}
	if loser == "" {
		t.Fatalf("both payloads cannot coexist in one object: %q", got)
	}
	temps, err := filepath.Glob(filepath.Join(root, ".compactfs-put-*"))
	if err != nil {
		t.Fatalf("glob afero temporary files: %v", err)
	}
	if len(temps) != 0 {
		t.Fatalf("afero temporary files leaked: %v", temps)
	}
	t.Logf("both processes returned success; payload from %s survived and %s was lost", got, loser)
}

// TestArrayRejectsAferoOwnerMembersWithoutMutation keeps Afero out of mutable
// array groups: its publication primitive has no cross-process owner marker,
// so mutations must fail closed before touching any object.
func TestArrayRejectsAferoOwnerMembersWithoutMutation(t *testing.T) {
	firstRoot := t.TempDir()
	secondRoot := t.TempDir()
	first, err := NewAfero(afero.NewOsFs(), firstRoot)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewAfero(afero.NewOsFs(), secondRoot)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	array, err := NewArray(ctx, ArrayOptions{
		ID:    "afero-ownerless",
		Level: "raid1",
		Members: []ArrayMember{
			{ID: "first", Backend: first},
			{ID: "second", Backend: second},
		},
	})
	if err != nil {
		t.Fatalf("initialize array over afero leaves: %v", err)
	}
	before := snapshotAferoTree(t, firstRoot, secondRoot)
	operations := []struct {
		name string
		run  func() error
	}{
		{"put", func() error { return array.Put(ctx, "obj", strings.NewReader("payload"), int64(len("payload"))) }},
		{"put-immutable", func() error {
			return array.PutImmutable(ctx, "obj", strings.NewReader("payload"), int64(len("payload")))
		}},
		{"delete", func() error { return array.Delete(ctx, "obj") }},
		{"repair", func() error { return array.Repair(ctx, "obj") }},
	}
	for _, operation := range operations {
		err := operation.run()
		if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrNotSupported) {
			t.Fatalf("%s over afero owner members err=%v want ErrArrayUnavailable and ErrNotSupported", operation.name, err)
		}
	}
	after := snapshotAferoTree(t, firstRoot, secondRoot)
	if strings.Join(before, "\n") != strings.Join(after, "\n") {
		t.Fatalf("rejected mutations changed afero objects\nbefore=%v\nafter=%v", before, after)
	}
}

func snapshotAferoTree(t *testing.T, roots ...string) []string {
	t.Helper()
	var snapshot []string
	for _, root := range roots {
		err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if info.IsDir() {
				snapshot = append(snapshot, fmt.Sprintf("%s:%s:dir", root, relative))
				return nil
			}
			file, err := os.Open(path)
			if err != nil {
				return err
			}
			hasher := sha256.New()
			_, copyErr := io.Copy(hasher, file)
			closeErr := file.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
			snapshot = append(snapshot, fmt.Sprintf("%s:%s:%d:%s", root, relative, info.Size(), hex.EncodeToString(hasher.Sum(nil))))
			return nil
		})
		if err != nil {
			t.Fatalf("walk afero root %s: %v", root, err)
		}
	}
	sort.Strings(snapshot)
	return snapshot
}
