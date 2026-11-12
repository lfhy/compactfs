package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

type nativeReplayOwnerFixture struct {
	data []byte
	want map[string]string
	seq  uint64
}

// The first four frames are a complete checkpoint. Later frames overwrite,
// delete and insert keys on both sides of the tree, including opaque values.
func newNativeReplayOwnerFixture(t testing.TB) nativeReplayOwnerFixture {
	t.Helper()
	fixture := nativeReplayOwnerFixture{data: nativeHeader(nativeHeaderSize, 0), want: make(map[string]string)}
	appendFrame := func(ops []nativeMutation) {
		fixture.seq++
		frame, err := nativeEncodeFrame(fixture.seq, ops)
		if err != nil {
			t.Fatal(err)
		}
		fixture.data = append(fixture.data, frame...)
		for _, op := range ops {
			if op.remove {
				delete(fixture.want, op.key)
			} else {
				fixture.want[op.key] = string(op.value)
			}
		}
	}
	for frame := 0; frame < 4; frame++ {
		var ops []nativeMutation
		for item := 0; item < 64; item++ {
			index := frame*64 + item
			key, err := nativeKey([]byte("replay"), []byte(fmt.Sprintf("k%03d", index)))
			if err != nil {
				t.Fatal(err)
			}
			ops = append(ops, nativeMutation{key: key, value: []byte(fmt.Sprintf("seed-%03d", index))})
		}
		appendFrame(ops)
	}
	copy(fixture.data, nativeHeader(uint64(len(fixture.data)), fixture.seq))
	rng := rand.New(rand.NewSource(20261113))
	for frame := 0; frame < 16; frame++ {
		var ops []nativeMutation
		for item := 0; item < 16; item++ {
			index := 32 + rng.Intn(192) // Keep low/high keys for the later snapshot test.
			bucket := []byte("replay")
			if item%7 == 0 {
				bucket = []byte{0xff, 0, 'b'}
			}
			key, err := nativeKey(bucket, []byte(fmt.Sprintf("k%03d", index)))
			if err != nil {
				t.Fatal(err)
			}
			op := nativeMutation{key: key, remove: item%3 == 0}
			if !op.remove && item%5 != 0 {
				op.value = []byte{byte(frame), 0, byte(item), 0xff}
			}
			ops = append(ops, op)
		}
		appendFrame(ops)
	}
	return fixture
}

func nativeReplayOwnerFile(t testing.TB, data []byte) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), nativeFileName)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func TestNativeReplayPrivateOwnerCheckpointAndFrames(t *testing.T) {
	fixture := newNativeReplayOwnerFixture(t)
	file := nativeReplayOwnerFile(t, fixture.data)
	root, seq, err := nativeReplay(file)
	if err != nil || seq != fixture.seq {
		t.Fatal("replay", seq, err)
	}
	nativeOwnershipModel(t, root, fixture.want)
	got, err := os.ReadFile(file.Name())
	if err != nil || !bytes.Equal(got, fixture.data) {
		t.Fatal("complete replay rewrote its WAL", err)
	}
	// Rebuilding the same WAL must not hand a later engine the same mutable
	// node graph; a subsequent writer still observes immutable old roots.
	other, otherSeq, err := nativeReplay(file)
	if err != nil || otherSeq != seq {
		t.Fatal("second independent replay", otherSeq, err)
	}
	if other == root {
		t.Fatal("independent replay reused the earlier graph")
	}
	nativeOwnershipModel(t, other, fixture.want)
	nativeOwnershipModel(t, root, fixture.want)
}

func TestNativeReplayPrivateOwnerLateFailures(t *testing.T) {
	fixture := newNativeReplayOwnerFixture(t)
	key, err := nativeKey([]byte("replay"), []byte("k255"))
	if err != nil {
		t.Fatal(err)
	}
	frame, err := nativeEncodeFrame(fixture.seq+1, []nativeMutation{{key: key, value: []byte("unaccepted")}})
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range []string{"header-crc", "payload-crc", "decoded-opcode", "sequence", "checkpoint-count", "checkpoint-mid-frame"} {
		t.Run(failure, func(t *testing.T) {
			data := bytes.Clone(fixture.data)
			bad := bytes.Clone(frame)
			switch failure {
			case "header-crc":
				bad[24] ^= 1
			case "payload-crc":
				bad[len(bad)-1] ^= 1
			case "decoded-opcode":
				bad[nativeFrameSize+4] = 3
				binary.BigEndian.PutUint32(bad[28:32], crc32.Checksum(bad[nativeFrameSize:], nativeCRC))
			case "sequence":
				binary.BigEndian.PutUint64(bad[16:24], fixture.seq+2)
				binary.BigEndian.PutUint32(bad[24:28], crc32.Checksum(bad[:24], nativeCRC))
			case "checkpoint-count":
				copy(data, nativeHeader(uint64(len(data)+len(bad)), fixture.seq+2))
			case "checkpoint-mid-frame":
				copy(data, nativeHeader(uint64(len(data)+nativeFrameSize+5), fixture.seq+1))
			}
			data = append(data, bad...)
			file := nativeReplayOwnerFile(t, data)
			root, seq, err := nativeReplay(file)
			if err == nil || root != nil || seq != 0 {
				t.Fatal("late corrupt frame exposed partial rebuilt state", seq, err)
			}
			got, readErr := os.ReadFile(file.Name())
			if readErr != nil || !bytes.Equal(got, data) {
				t.Fatal("complete corruption was truncated or rewritten", readErr)
			}
		})
	}
}

func TestNativeReplayPrivateOwnerIncompleteTail(t *testing.T) {
	fixture := newNativeReplayOwnerFixture(t)
	key, err := nativeKey([]byte("replay"), []byte("k255"))
	if err != nil {
		t.Fatal(err)
	}
	frame, err := nativeEncodeFrame(fixture.seq+1, []nativeMutation{{key: key, value: []byte("must-not-appear")}, {key: key, remove: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, cut := range []int{1, nativeFrameSize - 1, nativeFrameSize, len(frame) - 1} {
		t.Run(fmt.Sprintf("cut-%d", cut), func(t *testing.T) {
			data := append(bytes.Clone(fixture.data), frame[:cut]...)
			file := nativeReplayOwnerFile(t, data)
			root, seq, err := nativeReplay(file)
			if err != nil || seq != fixture.seq {
				t.Fatal("incomplete tail", seq, err)
			}
			nativeOwnershipModel(t, root, fixture.want)
			got, err := os.ReadFile(file.Name())
			if err != nil || !bytes.Equal(got, fixture.data) {
				t.Fatal("tail did not truncate to the last full frame", err)
			}
		})
	}
}

func TestNativeReplayedRootIsolatedFromLaterUpdates(t *testing.T) {
	fixture := newNativeReplayOwnerFixture(t)
	e, err := nativeOpenBytes(t, fixture.data)
	if err != nil {
		t.Fatal(err)
	}
	root, err := e.state()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := e.View(ctx, func(snapshot ReadTx) error {
		if err := e.Update(ctx, func(tx Tx) error {
			// Repeated prefix writes copy one path, while later edits touch
			// previously untouched subtrees after private reuse activates.
			for i := 0; i < nativeOwnerFunctionalPrefix; i++ {
				if err := tx.Put([]byte("replay"), []byte("k000"), []byte("prefix")); err != nil {
					return err
				}
			}
			for _, key := range []string{"k255", "k224", "k031"} {
				if err := tx.Put([]byte("replay"), []byte(key), []byte("changed")); err != nil {
					return err
				}
			}
			return tx.Delete([]byte("replay"), []byte("k254"))
		}); err != nil {
			return err
		}
		for _, key := range []string{"k000", "k031", "k224", "k254", "k255"} {
			value, err := snapshot.Get([]byte("replay"), []byte(key))
			if err != nil || string(value) != "seed-"+key[1:] {
				return fmt.Errorf("update changed the replayed View at %s: %q, %v", key, value, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	nativeOwnershipModel(t, root, fixture.want)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	// A second Open obtains a new replay owner, then a new prepared attempt.
	next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if err := next.Update(ctx, func(tx Tx) error {
		for i := 0; i < 12; i++ {
			if err := tx.Put([]byte("replay"), []byte(fmt.Sprintf("k%03d", i)), []byte("second-open")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	nativeOwnershipModel(t, root, fixture.want)
	if err := next.View(ctx, func(tx ReadTx) error {
		_, err := tx.Get([]byte("replay"), []byte("k254"))
		if !errors.Is(err, ErrNotFound) {
			return fmt.Errorf("deleted key resurrected after reopen: %v", err)
		}
		value, err := tx.Get([]byte("replay"), []byte("k255"))
		if err != nil || string(value) != "changed" {
			return fmt.Errorf("reopen lost complete updates: %q, %v", value, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestNativeReplayedRootExhaustedOwnerFallback(t *testing.T) {
	fixture := newNativeReplayOwnerFixture(t)
	root, _, err := nativeReplay(nativeReplayOwnerFile(t, fixture.data))
	if err != nil {
		t.Fatal(err)
	}
	// Use the existing local fallback state; never reset or exhaust the global
	// allocator shared by concurrently opened engines.
	owner := nativeTreeOwner{generation: nativeOwnerExhausted}
	updated := root
	want := nativeOwnershipCopy(fixture.want)
	for i := 0; i < 16; i++ {
		key, err := nativeKey([]byte("replay"), []byte(fmt.Sprintf("k%03d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if i%3 == 0 {
			updated = owner.delete(updated, key)
			delete(want, key)
		} else {
			updated = owner.put(updated, key, []byte("fallback"))
			want[key] = "fallback"
		}
	}
	nativeOwnershipModel(t, updated, want)
	nativeOwnershipModel(t, root, fixture.want)
}
