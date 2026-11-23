package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const arrayCrashKey = "chunks/crash-boundary"

type arrayCrashLayout struct {
	level       string
	members     int
	group, k, m int
}

// Every configured layout uses real Local members below an isolated temporary
// root. RAID0/10 have narrower record groups, so only the boundaries which
// actually exist for that geometry are exercised.
var arrayCrashLayouts = []arrayCrashLayout{
	{level: "raid0", members: 3},
	{level: "raid1", members: 3},
	{level: "raid5", members: 4},
	{level: "raid6", members: 5},
	{level: "raid10", members: 6},
	{level: "raid50", members: 6, group: 3},
	{level: "raid60", members: 8, group: 4},
	{level: "ec", members: 6, k: 4, m: 2},
}

func arrayCrashPayload(seed byte) []byte {
	payload := make([]byte, 13<<10)
	for i := range payload {
		payload[i] = seed + byte((i*17)%251)
	}
	return payload
}

// The wrapper delegates all storage to Local. It pauses only after a real
// durable record Put, before one real replica Put, or around a real part
// Delete. No server, user data, or shared device is involved.
type arrayCrashGate struct {
	mode      string
	status    *os.File
	firstDone chan struct{}
}

func (g *arrayCrashGate) reached(ctx context.Context) error {
	if _, err := g.status.Write([]byte{1}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

type arrayCrashLocal struct {
	*Local
	gate *arrayCrashGate
	pos  int
}

func (b *arrayCrashLocal) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if key != arrayRecordKey(arrayCrashKey) {
		return b.Local.Put(ctx, key, r, size)
	}
	switch b.gate.mode {
	case "primary":
		if b.pos == 0 {
			if err := b.Local.Put(ctx, key, r, size); err != nil {
				return err
			}
			return b.gate.reached(ctx)
		}
	case "replica":
		switch {
		case b.pos == 1:
			if err := b.Local.Put(ctx, key, r, size); err != nil {
				return err
			}
			close(b.gate.firstDone)
			return nil
		case b.pos >= 2:
			// Record replicas run concurrently. Hold every later replica so
			// exactly one completed and one blocked replica are observable,
			// independent of scheduler order or group width.
			select {
			case <-b.gate.firstDone:
			case <-ctx.Done():
				return ctx.Err()
			}
			if b.pos == 2 {
				return b.gate.reached(ctx)
			}
			<-ctx.Done()
			return ctx.Err()
		}
	}
	return b.Local.Put(ctx, key, r, size)
}

func (b *arrayCrashLocal) Delete(ctx context.Context, key string) error {
	if b.gate.mode != "part-delete" || !strings.HasPrefix(key, arrayPrefix+"parts/") || strings.Contains(key, "/locks/") {
		return b.Local.Delete(ctx, key)
	}
	switch b.pos {
	case 0:
		if b.gate.firstDone == nil {
			// Single-member groups have no second part delete to order after;
			// the tombstone is already durable at this boundary.
			return b.gate.reached(ctx)
		}
		if err := b.Local.Delete(ctx, key); err != nil {
			return err
		}
		close(b.gate.firstDone)
		return nil
	case 1:
		select {
		case <-b.gate.firstDone:
			return b.gate.reached(ctx)
		case <-ctx.Done():
			return ctx.Err()
		}
	default:
		return b.Local.Delete(ctx, key)
	}
}

func arrayCrashOpen(t *testing.T, root string, layout arrayCrashLayout, existing bool) (*Array, []*Local) {
	t.Helper()
	opts := ArrayOptions{ID: "process-crash-" + layout.level, Level: layout.level, GroupSize: layout.group, DataShards: layout.k, ParityShards: layout.m, TempDir: filepath.Join(root, "spool")}
	if err := os.MkdirAll(opts.TempDir, 0o700); err != nil {
		t.Fatal("create isolated spool failed")
	}
	members := make([]*Local, layout.members)
	for i := range members {
		local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
		if err != nil {
			t.Fatal("open isolated Local member failed")
		}
		members[i] = local
		opts.Members = append(opts.Members, ArrayMember{ID: fmt.Sprintf("member-%d", i), Backend: local})
	}
	var (
		a   *Array
		err error
	)
	if existing {
		a, err = NewExistingArray(context.Background(), opts)
	} else {
		a, err = NewArray(context.Background(), opts)
	}
	if err != nil {
		t.Fatal("open isolated Array failed")
	}
	return a, members
}

// The child has its own Array instance and actual filesystem descriptors. It
// cannot complete after reporting the gate; the parent kills only this child.
func TestArrayCrashProcessChild(t *testing.T) {
	if os.Getenv("CPFS_ARRAY_CRASH_CHILD") != "1" {
		return
	}
	root, level, mode := os.Getenv("CPFS_ARRAY_CRASH_ROOT"), os.Getenv("CPFS_ARRAY_CRASH_LEVEL"), os.Getenv("CPFS_ARRAY_CRASH_MODE")
	var layout arrayCrashLayout
	found := false
	for _, candidate := range arrayCrashLayouts {
		if candidate.level == level {
			layout, found = candidate, true
		}
	}
	if root == "" || !found || (mode != "primary" && mode != "replica" && mode != "part-delete") {
		t.Fatal("invalid child configuration")
	}
	status := os.NewFile(3, "array-crash-status")
	if status == nil {
		t.Fatal("child status pipe unavailable")
	}
	defer status.Close()
	a, locals := arrayCrashOpen(t, root, layout, true)
	gate := &arrayCrashGate{mode: mode, status: status, firstDone: make(chan struct{})}
	if a.width < 2 {
		gate.firstDone = nil
	}
	for pos, index := range a.members(arrayCrashKey) {
		a.options.Members[index].Backend = &arrayCrashLocal{Local: locals[index], gate: gate, pos: pos}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if mode == "part-delete" {
		_ = a.Delete(ctx, arrayCrashKey)
	} else {
		payload := arrayCrashPayload(93)
		_ = a.Put(ctx, arrayCrashKey, bytes.NewReader(payload), int64(len(payload)))
	}
	// A normal return, including timeout, means the parent never saw the
	// requested crash window and must not treat the child as evidence.
	t.Fatal("child mutation returned before the parent killed it")
}

// The child is intentionally SIGKILLed, so a race detector cannot communicate
// its exit code. Detect any output (including a race report) without relaying
// its contents or retaining an unbounded buffer.
type arrayCrashOutput struct{ bytes atomic.Int64 }

func (o *arrayCrashOutput) Write(p []byte) (int, error) {
	o.bytes.Add(int64(len(p)))
	return len(p), nil
}

func arrayCrashKillChild(t *testing.T, root, level, mode string) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal("find test executable failed")
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal("create child status pipe failed")
	}
	defer reader.Close()
	defer writer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestArrayCrashProcessChild$", "-test.count=1")
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "CPFS_ARRAY_CRASH_") && !strings.HasPrefix(e, "GORACE=") {
			cmd.Env = append(cmd.Env, e)
		}
	}
	cmd.Env = append(cmd.Env, "GORACE=halt_on_error=1", "CPFS_ARRAY_CRASH_CHILD=1", "CPFS_ARRAY_CRASH_ROOT="+root, "CPFS_ARRAY_CRASH_LEVEL="+level, "CPFS_ARRAY_CRASH_MODE="+mode)
	cmd.ExtraFiles = []*os.File{writer}
	output := &arrayCrashOutput{}
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Start(); err != nil {
		t.Fatal("start owned crash child failed")
	}
	_ = writer.Close()
	waited := false
	defer func() {
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	ready := make(chan error, 1)
	go func() {
		var token [1]byte
		_, err := io.ReadFull(reader, token[:])
		if err == nil && token[0] != 1 {
			err = errors.New("unexpected child gate token")
		}
		ready <- err
	}()
	select {
	case err := <-ready:
		if err != nil {
			t.Fatal("child exited before requested crash gate")
		}
	case <-ctx.Done():
		t.Fatal("child did not reach requested crash gate")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal("kill owned child failed")
	}
	err = cmd.Wait()
	waited = true
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatal("child did not terminate by signal")
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatal("child termination was not SIGKILL")
	}
	if output.bytes.Load() != 0 {
		t.Fatal("crash child emitted unexpected output, possibly including a race report")
	}
}

func arrayCrashRecord(t *testing.T, b *Local) []byte {
	t.Helper()
	r, err := b.Get(context.Background(), arrayRecordKey(arrayCrashKey))
	if err != nil {
		t.Fatal("read record failed")
	}
	data, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if readErr != nil || closeErr != nil {
		t.Fatal("read record bytes failed")
	}
	return data
}

func arrayCrashRead(t *testing.T, a *Array, want []byte) {
	t.Helper()
	r, err := a.Get(context.Background(), arrayCrashKey)
	if err != nil {
		t.Fatal("read recovered array object failed")
	}
	data, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(data, want) {
		t.Fatal("recovered array object differs")
	}
}

func arrayCrashVerifyParts(t *testing.T, a *Array, record *arrayRecord, want []byte) {
	t.Helper()
	if record.deleted || record.digest != sha256.Sum256(want) || record.size != int64(len(want)) {
		t.Fatal("record does not describe the expected data")
	}
	for pos, index := range a.members(arrayCrashKey) {
		part, err := a.downloadPart(context.Background(), record, pos, index)
		if err != nil {
			t.Fatalf("record shard %d is incomplete", pos)
		}
		if err := part.Close(); err != nil {
			t.Fatal("close shard failed")
		}
	}
}

// This is an explicitly offline maintenance action, not automatic recovery or
// evidence that marker removal is safe while an unknown writer might be live.
func arrayCrashRemoveStoppedWriterMarker(t *testing.T, a *Array) {
	t.Helper()
	ctx := context.Background()
	info, err := a.InspectMutationLock(ctx, arrayCrashKey)
	if err != nil || len(info.Fingerprint) != 64 || info.MarkerBytes != 32 {
		t.Fatal("crashed writer marker missing or invalid")
	}
	wrong := []byte(info.Fingerprint)
	if wrong[0] == '0' {
		wrong[0] = '1'
	} else {
		wrong[0] = '0'
	}
	if err := a.RemoveMutationLock(ctx, arrayCrashKey, string(wrong)); !errors.Is(err, ErrOwnerChanged) {
		t.Fatal("wrong marker fingerprint was not rejected")
	}
	current, err := a.InspectMutationLock(ctx, arrayCrashKey)
	if err != nil || current.Fingerprint != info.Fingerprint {
		t.Fatal("rejected marker cleanup changed the original marker")
	}
	if err := a.RemoveMutationLock(ctx, arrayCrashKey, info.Fingerprint); err != nil {
		t.Fatal("offline marker cleanup failed")
	}
	if _, err := a.InspectMutationLock(ctx, arrayCrashKey); !errors.Is(err, ErrNotFound) {
		t.Fatal("marker remained after authorized offline cleanup")
	}
}

func arrayCrashModes(width int) []string {
	modes := []string{"primary", "part-delete"}
	if width >= 3 {
		modes = append(modes, "replica")
	}
	return modes
}

func TestArrayProcessSIGKILLMutationBoundaries(t *testing.T) {
	for _, layout := range arrayCrashLayouts {
		for _, mode := range arrayCrashModes(arrayCrashWidth(layout)) {
			t.Run(layout.level+"/"+mode, func(t *testing.T) {
				testArrayCrashBoundary(t, layout, mode)
			})
		}
	}
}

func arrayCrashWidth(layout arrayCrashLayout) int {
	switch layout.level {
	case "raid0":
		return 1
	case "raid10":
		return 2
	case "raid50", "raid60":
		return layout.group
	}
	return layout.members
}

func testArrayCrashBoundary(t *testing.T, layout arrayCrashLayout, mode string) {
	ctx := context.Background()
	root := t.TempDir()
	a, members := arrayCrashOpen(t, root, layout, false)
	old, fresh := arrayCrashPayload(7), arrayCrashPayload(93)
	if err := a.Put(ctx, arrayCrashKey, bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal("initial acknowledged write failed")
	}
	indices := a.members(arrayCrashKey)
	original := arrayCrashRecord(t, members[indices[0]])
	for _, index := range indices {
		if !bytes.Equal(arrayCrashRecord(t, members[index]), original) {
			t.Fatal("initial record replicas disagree")
		}
	}
	arrayCrashKillChild(t, root, layout.level, mode)
	// A new instance reopens the same on-disk Local members after the
	// independent writer has definitely exited and been reaped.
	a, members = arrayCrashOpen(t, root, layout, true)
	if err := a.Repair(ctx, arrayCrashKey); !errors.Is(err, ErrArrayBusy) {
		t.Fatal("crashed owner marker did not block mutation")
	}
	indices = a.members(arrayCrashKey)
	if mode == "part-delete" {
		records := make([][]byte, len(indices))
		for pos, index := range indices {
			records[pos] = arrayCrashRecord(t, members[index])
			if pos > 0 && !bytes.Equal(records[0], records[pos]) {
				t.Fatal("tombstone replicas diverged before shard cleanup")
			}
		}
		tomb, err := a.parseRecord(records[0], arrayCrashKey)
		if err != nil || !tomb.deleted || tomb.digest != sha256.Sum256(old) {
			t.Fatal("incomplete delete has unexpected tombstone")
		}
		if len(indices) == 1 {
			if _, err := members[indices[0]].Stat(ctx, tomb.partKey(0)); err != nil {
				t.Fatal("single-member delete removed its part before the crash gate")
			}
		} else {
			if _, err := members[indices[0]].Stat(ctx, tomb.partKey(0)); !errors.Is(err, ErrNotFound) {
				t.Fatal("first shard was not deleted before crash")
			}
			if _, err := members[indices[1]].Stat(ctx, tomb.partKey(1)); err != nil {
				t.Fatal("blocked shard was deleted before crash")
			}
		}
		if r, err := a.Get(ctx, arrayCrashKey); !errors.Is(err, ErrNotFound) || r != nil {
			if r != nil {
				_ = r.Close()
			}
			t.Fatal("incomplete delete resurrected data")
		}
		arrayCrashRemoveStoppedWriterMarker(t, a)
		if err := a.Repair(ctx, arrayCrashKey); !errors.Is(err, ErrNotFound) {
			t.Fatal("offline tombstone repair failed")
		}
		if err := a.Delete(ctx, arrayCrashKey); !errors.Is(err, ErrNotFound) || err.Error() != ErrNotFound.Error() {
			t.Fatal("retry did not finish incomplete part cleanup")
		}
		for pos, index := range indices {
			if _, err := members[index].Stat(ctx, tomb.partKey(pos)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("shard %d survived delete retry", pos)
			}
		}
		reopened, _ := arrayCrashOpen(t, root, layout, true)
		if r, err := reopened.Get(ctx, arrayCrashKey); !errors.Is(err, ErrNotFound) || r != nil {
			if r != nil {
				_ = r.Close()
			}
			t.Fatal("deleted object reappeared after reopen")
		}
		return
	}

	published := arrayCrashRecord(t, members[indices[0]])
	newRecord, err := a.parseRecord(published, arrayCrashKey)
	if err != nil {
		t.Fatal("primary record after crash is invalid")
	}
	oldRecord, err := a.parseRecord(original, arrayCrashKey)
	if err != nil {
		t.Fatal("previously acknowledged record is invalid")
	}
	arrayCrashVerifyParts(t, a, oldRecord, old)
	arrayCrashVerifyParts(t, a, newRecord, fresh)
	publishedCount := 1
	if mode == "replica" {
		publishedCount = 2
	}
	observed := make([][]byte, len(indices))
	divergent := false
	for pos, index := range indices {
		got := arrayCrashRecord(t, members[index])
		observed[pos] = got
		want := original
		if pos < publishedCount {
			want = published
		} else {
			divergent = true
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("crash did not preserve the %s boundary on member position %d", mode, pos)
		}
		if !bytes.Equal(got, original) && !bytes.Equal(got, published) {
			t.Fatal("unexpected third record after crash")
		}
	}
	if divergent {
		if r, err := a.Get(ctx, arrayCrashKey); !errors.Is(err, ErrArrayRecordDivergence) || !errors.Is(err, ErrArrayUnavailable) || r != nil {
			if r != nil {
				_ = r.Close()
			}
			t.Fatal("divergent crash records did not fail closed")
		}
		if err := a.Put(ctx, arrayCrashKey, bytes.NewReader(fresh), int64(len(fresh))); !errors.Is(err, ErrArrayBusy) {
			t.Fatal("unstopped crashed owner allowed a replacement write")
		}
	} else {
		arrayCrashRead(t, a, fresh)
	}
	arrayCrashRemoveStoppedWriterMarker(t, a)
	if divergent {
		if err := a.Repair(ctx, arrayCrashKey); !errors.Is(err, ErrArrayRecordDivergence) || !errors.Is(err, ErrArrayUnavailable) {
			t.Fatal("repair selected an ambiguous record automatically")
		}
		for pos, index := range indices {
			if !bytes.Equal(arrayCrashRecord(t, members[index]), observed[pos]) {
				t.Fatal("rejected repair changed an ambiguous record")
			}
		}
		selected, want := original, old
		if mode == "replica" {
			selected, want = published, fresh
		}
		selectedRecord, err := a.parseRecord(selected, arrayCrashKey)
		if err != nil {
			t.Fatal("explicitly selected record is invalid")
		}
		arrayCrashVerifyParts(t, a, selectedRecord, want)
		// Test-only operator selection: all writers are stopped, the complete
		// selected representation has been verified, and exact record bytes are
		// published to every isolated Local member.
		for _, index := range indices {
			if err := members[index].Put(ctx, arrayRecordKey(arrayCrashKey), bytes.NewReader(selected), int64(len(selected))); err != nil {
				t.Fatal("publish explicit recovery selection failed")
			}
		}
		if err := a.Repair(ctx, arrayCrashKey); err != nil {
			t.Fatal("repair after explicit selection failed")
		}
		arrayCrashRead(t, a, want)
		reopened, _ := arrayCrashOpen(t, root, layout, true)
		arrayCrashRead(t, reopened, want)
		return
	}
	if err := a.Repair(ctx, arrayCrashKey); err != nil {
		t.Fatal("repair of an unambiguous committed record failed")
	}
	arrayCrashRead(t, a, fresh)
	reopened, _ := arrayCrashOpen(t, root, layout, true)
	arrayCrashRead(t, reopened, fresh)
}
