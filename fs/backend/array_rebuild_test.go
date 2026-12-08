package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils"
)

func arrayRebuildPayload(label string, size int) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i*17 + len(label))
	}
	if size >= len(label) {
		copy(payload, label)
	}
	return payload
}

func verifyArrayRebuildParts(t *testing.T, a *Array, key string) {
	t.Helper()
	ctx := context.Background()
	record, err := a.readRecord(ctx, key)
	if err != nil {
		t.Fatalf("%s: read record after rebuild: %v", key, err)
	}
	if record.deleted {
		return
	}
	indices := a.members(key)
	for pos, index := range indices {
		part, err := a.downloadPart(ctx, record, pos, index)
		if err != nil {
			t.Fatalf("%s: member %d part %d after rebuild: %v", key, index, pos, err)
		}
		data, readErr := io.ReadAll(part.File)
		closeErr := part.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("%s: read member %d part %d: %v %v", key, index, pos, readErr, closeErr)
		}
		sum := sha256.Sum256(data)
		if sum != record.hashes[pos] {
			t.Fatalf("%s: member %d part %d digest differs after rebuild", key, index, pos)
		}
	}
}

func TestArrayBackgroundRebuildRestoresReplacedMember(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid1", 3, 0, 0, 0}, {"raid5", 4, 0, 0, 0}, {"raid6", 5, 0, 0, 0},
		{"raid10", 6, 0, 0, 0}, {"raid50", 6, 3, 0, 0}, {"raid60", 8, 4, 0, 0}, {"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			a, faults := testArray(t, c.level, c.n, c.group, c.k, c.m)
			payloads := make(map[string][]byte)
			for i := 0; i < 12; i++ {
				key := fmt.Sprintf("chunks/rebuild-%02d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 3}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("%s: seed %s: %v", c.level, key, err)
				}
				payloads[key] = payload
			}
			faults[0].Memory = NewMemory()
			stateDir := filepath.Join(t.TempDir(), "operator-state")
			options := ArrayRebuildOptions{StateDirectory: stateDir}
			status, err := a.RunRebuild(ctx, options)
			if err != nil {
				t.Fatalf("%s: rebuild: %v", c.level, err)
			}
			if status.State != arrayRebuildComplete || status.Processed != len(payloads) || status.Total != len(payloads) || status.Failed != 0 || status.Repaired == 0 {
				t.Fatalf("%s: unexpected rebuild status: %+v", c.level, status)
			}
			for key, payload := range payloads {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("%s: %s readback differs after rebuild", c.level, key)
				}
				verifyArrayRebuildParts(t, a, key)
			}
			if err := a.checkMember(ctx, 0); err != nil {
				t.Fatalf("%s: replacement member superblock was not restored: %v", c.level, err)
			}
			// A completed state is terminal unless the operator explicitly
			// asks for another scan.
			again, err := a.RunRebuild(ctx, options)
			if err != nil || again.State != arrayRebuildComplete || again.Repaired != status.Repaired || again.Cursor != status.Cursor {
				t.Fatalf("%s: completed rebuild was not idempotent: %+v %v", c.level, again, err)
			}
			restarted, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDir, Restart: true})
			if err != nil || restarted.State != arrayRebuildComplete || restarted.Repaired != len(payloads) || restarted.Processed != len(payloads) {
				t.Fatalf("%s: explicit restart did not rescan: %+v %v", c.level, restarted, err)
			}
		})
	}
}

func TestArrayRebuildResumesFromDurableCursor(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid5", 4, 0, 0, 0)
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("chunks/resume-%02d", i)
		payload := arrayRebuildPayload(key, 1024+i)
		if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
	}
	faults[0].Memory = NewMemory()
	stateDir := filepath.Join(t.TempDir(), "state")
	cancelCtx, cancel := context.WithCancel(ctx)
	var once sync.Once
	steps := 0
	arrayRebuildStepHook = func(key string) error {
		steps++
		if steps == 3 {
			once.Do(cancel)
		}
		return nil
	}
	defer func() { arrayRebuildStepHook = nil }()
	status, err := a.RunRebuild(cancelCtx, ArrayRebuildOptions{StateDirectory: stateDir})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled rebuild err=%v want context.Canceled", err)
	}
	if status.State != arrayRebuildRebuilding || status.Cursor == "" || status.Processed >= status.Total {
		t.Fatalf("canceled rebuild did not persist a resumable cursor: %+v", status)
	}
	cursor := status.Cursor
	var resumed []string
	arrayRebuildStepHook = func(key string) error {
		resumed = append(resumed, key)
		return nil
	}
	status, err = a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDir})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if status.State != arrayRebuildComplete || status.Total != 10 {
		t.Fatalf("resume did not complete the same scan: %+v", status)
	}
	if len(resumed) == 0 || resumed[0] <= cursor {
		t.Fatalf("resume processed %q before/at cursor %q", firstOrEmpty(resumed), cursor)
	}
}

func firstOrEmpty(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func TestArrayRebuildRejectsForeignOrUnknownState(t *testing.T) {
	ctx := context.Background()
	a, _ := testArray(t, "raid5", 4, 0, 0, 0)
	stateDir := filepath.Join(t.TempDir(), "state")
	path, err := a.rebuildStatePath(ArrayRebuildOptions{StateDirectory: stateDir}, true)
	if err != nil {
		t.Fatal(err)
	}
	foreign := arrayRebuildState{
		Format: arrayRebuildStateFormat, Version: arrayRebuildStateVersion,
		Array: "array-v1:ffff", Level: "raid5", State: arrayRebuildComplete,
		UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := publishArrayRebuildState(path, foreign); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ReadRebuildStatus(ArrayRebuildOptions{StateDirectory: stateDir}); err == nil || !strings.Contains(err.Error(), "different array") {
		t.Fatalf("foreign rebuild state err=%v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	decoded["version"] = float64(2)
	raw, err = json.Marshal(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ReadRebuildStatus(ArrayRebuildOptions{StateDirectory: stateDir}); err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("unknown rebuild version err=%v", err)
	}
	if _, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDir}); err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("rebuild accepted an unknown state version: %v", err)
	}
}

func TestArrayRebuildRejectsConcurrentRunner(t *testing.T) {
	ctx := context.Background()
	a, _ := testArray(t, "raid5", 4, 0, 0, 0)
	options := ArrayRebuildOptions{StateDirectory: filepath.Join(t.TempDir(), "state")}
	path, err := a.rebuildStatePath(options, true)
	if err != nil {
		t.Fatal(err)
	}
	release, err := utils.LockState(path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := a.RunRebuild(ctx, options); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("concurrent rebuild err=%v", err)
	}
}

func TestArrayRebuildRejectsRaid0MissingMember(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid0", 3, 0, 0, 0)
	payload := []byte("raid0 has no redundancy")
	if err := a.Put(ctx, "chunks/raid0", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	faults[0].Memory = NewMemory()
	if _, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: filepath.Join(t.TempDir(), "state")}); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("raid0 rebuild err=%v want ErrArrayUnavailable", err)
	}
}

func TestArrayRebuildRepairsCorruptPartWithAllMembersOnline(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid5", 4, 0, 0, 0)
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("chunks/corrupt-%02d", i)
		payload := arrayRebuildPayload(key, 8192+i)
		if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
	}
	record, err := a.readRecord(ctx, "chunks/corrupt-01")
	if err != nil {
		t.Fatal(err)
	}
	index := a.members(record.key)[0]
	if err := faults[index].Memory.Put(ctx, record.partKey(0), strings.NewReader("corrupt"), 7); err != nil {
		t.Fatal(err)
	}
	status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: filepath.Join(t.TempDir(), "state")})
	if err != nil {
		t.Fatalf("rebuild corrupt part: %v", err)
	}
	if status.State != arrayRebuildComplete || status.Repaired == 0 {
		t.Fatalf("unexpected corrupt-part rebuild status: %+v", status)
	}
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("chunks/corrupt-%02d", i)
		payload := arrayRebuildPayload(key, 8192+i)
		if got := readArray(t, a, key); !bytes.Equal(got, payload) {
			t.Fatalf("%s readback differs after corrupt-part rebuild", key)
		}
		verifyArrayRebuildParts(t, a, key)
	}
}

func TestArrayRebuildLetsIndependentWritesProceed(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid50", 6, 3, 0, 0)
	var blockedKey, nextKey, otherKey string
	for i := 0; i < 512 && (blockedKey == "" || nextKey == "" || otherKey == ""); i++ {
		key := fmt.Sprintf("chunks/window-%d", i)
		usesReplaced := false
		for _, index := range a.members(key) {
			if index == 0 {
				usesReplaced = true
			}
		}
		switch {
		case usesReplaced && blockedKey == "":
			blockedKey = key
		case usesReplaced && nextKey == "":
			nextKey = key
		case !usesReplaced && otherKey == "":
			otherKey = key
		}
	}
	if blockedKey == "" || nextKey == "" || otherKey == "" {
		t.Fatal("fixture could not find keys for the rebuild window")
	}
	seed := []byte("seeded before member replacement")
	if err := a.Put(ctx, blockedKey, bytes.NewReader(seed), int64(len(seed))); err != nil {
		t.Fatal(err)
	}
	faults[0].Memory = NewMemory()

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHook)
	arrayRebuildStepHook = func(string) error {
		once.Do(func() { close(entered) })
		<-release
		return nil
	}
	defer func() { arrayRebuildStepHook = nil }()
	stateDir := filepath.Join(t.TempDir(), "state")
	done := make(chan error, 1)
	go func() {
		_, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDir})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("rebuild did not reach its first object")
	}
	other := []byte("independent stripe write during rebuild")
	if err := a.Put(ctx, otherKey, bytes.NewReader(other), int64(len(other))); err != nil {
		t.Fatalf("independent stripe write blocked by rebuild: %v", err)
	}
	blocked := []byte("selected-stripe write before the member is restored")
	if err := a.Put(ctx, nextKey, bytes.NewReader(blocked), int64(len(blocked))); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("write selecting the empty replacement err=%v want ErrArrayUnavailable", err)
	}
	releaseHook()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("rebuild: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("rebuild did not finish")
	}
	if got := readArray(t, a, otherKey); !bytes.Equal(got, other) {
		t.Fatal("independent stripe write readback differs")
	}
	// The first repaired object initializes the replacement member, so the
	// same selected-group write now includes it normally.
	if err := a.Put(ctx, nextKey, bytes.NewReader(blocked), int64(len(blocked))); err != nil {
		t.Fatalf("selected-group write after rebuild: %v", err)
	}
	if got := readArray(t, a, nextKey); !bytes.Equal(got, blocked) {
		t.Fatal("post-rebuild write readback differs")
	}
	if got := readArray(t, a, blockedKey); !bytes.Equal(got, seed) {
		t.Fatal("seed object readback differs after rebuild")
	}
}
