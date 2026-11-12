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
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"
)

func openNativeTest(t *testing.T, policy SyncPolicy) *NativeEngine {
	t.Helper()
	e, err := OpenNative(filepath.Join(t.TempDir(), "metadata"), NativeOptions{SyncPolicy: policy})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}
func nativeCheckAVL(t *testing.T, n *nativeNode, lower, upper *string) int {
	t.Helper()
	if n == nil {
		return 0
	}
	if lower != nil && n.key <= *lower || upper != nil && n.key >= *upper {
		t.Fatal("unordered AVL node", n.key)
	}
	left, right := nativeCheckAVL(t, n.left, lower, &n.key), nativeCheckAVL(t, n.right, &n.key, upper)
	if left-right > 1 || right-left > 1 {
		t.Fatal("unbalanced AVL", left, right)
	}
	want := left
	if right > want {
		want = right
	}
	want++
	if nativeHeight(n) != want {
		t.Fatal("wrong AVL height", nativeHeight(n), want)
	}
	return want
}

func TestNativeAVLRandomizedPersistence(t *testing.T) {
	var root *nativeNode
	want := map[string]string{}
	rng := rand.New(rand.NewSource(20261112))
	var roots []*nativeNode
	var expected []map[string]string
	for i := 0; i < 5000; i++ {
		key := fmt.Sprintf("k%04d", rng.Intn(1000))
		if rng.Intn(3) == 0 {
			root = nativeDelete(root, key)
			delete(want, key)
		} else {
			value := fmt.Sprintf("v%05d", i)
			root = nativePut(root, key, []byte(value))
			want[key] = value
		}
		nativeCheckAVL(t, root, nil, nil)
		if i%500 == 0 {
			roots = append(roots, root)
			copy := map[string]string{}
			for k, v := range want {
				copy[k] = v
			}
			expected = append(expected, copy)
		}
	}
	roots = append(roots, root)
	expected = append(expected, want)
	for i, old := range roots {
		got := map[string]string{}
		it := nativeSeek(old, "")
		for n := it.next(); n != nil; n = it.next() {
			got[n.key] = string(n.value)
		}
		if !reflect.DeepEqual(got, expected[i]) {
			t.Fatal("old tree root changed", i)
		}
	}
}

func TestNativeTransactionsRangeAndOwnedSnapshots(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	bucket := []byte{'b', 0, 255}
	input := []byte("original")
	if err := e.Update(ctx, func(tx Tx) error {
		if err := tx.Put(bucket, []byte("a"), input); err != nil {
			return err
		}
		input[0] = 'X'
		for _, key := range []string{"a/", "a\xff", "b", "zero"} {
			if err := tx.Put(bucket, []byte(key), nil); err != nil {
				return err
			}
		}
		if err := tx.Put([]byte("other"), []byte("item"), []byte("other")); err != nil {
			return err
		}
		if value, err := tx.Get(bucket, []byte("a")); err != nil || string(value) != "original" {
			t.Fatal("overlay ownership", string(value), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.View(ctx, func(tx ReadTx) error {
		// A View may call Update without holding a RAM read lock. Its captured
		// root must remain an exact snapshot while the live root advances.
		if err := e.Update(ctx, func(write Tx) error { return write.Delete(bucket, []byte("a")) }); err != nil {
			return err
		}
		value, err := tx.Get(bucket, []byte("a"))
		if err != nil || string(value) != "original" {
			t.Fatal("snapshot advanced", string(value), err)
		}
		value[0] = 'Y'
		if v, _ := tx.Get(bucket, []byte("a")); string(v) != "original" {
			t.Fatal("Get leaked immutable value")
		}
		var keys []string
		if err := tx.(RangeReadTx).Range(bucket, []byte("a"), []byte("a/"), func(k, v []byte) (bool, error) {
			keys = append(keys, string(k))
			if len(v) > 0 {
				v[0] = 'Q'
			}
			return true, nil
		}); err != nil {
			return err
		}
		if !reflect.DeepEqual(keys, []string{"a\xff"}) {
			t.Fatal("prefix exclusive seek", keys)
		}
		var buckets []string
		if err := tx.(BucketReadTx).Buckets(func(b []byte) error { buckets = append(buckets, string(b)); return nil }); err != nil {
			return err
		}
		if !reflect.DeepEqual(buckets, []string{string(bucket), "other"}) {
			t.Fatal("bucket enumeration", buckets)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	abort := errors.New("abort")
	if err := e.Update(ctx, func(tx Tx) error { _ = tx.Put(bucket, []byte("aborted"), []byte("bad")); return abort }); !errors.Is(err, abort) {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	if err := e.Update(cancelled, func(tx Tx) error { _ = tx.Put(bucket, []byte("cancelled"), []byte("bad")); cancel(); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := e.View(ctx, func(tx ReadTx) error {
		for _, key := range []string{"a", "aborted", "cancelled"} {
			if _, err := tx.Get(bucket, []byte(key)); !errors.Is(err, ErrNotFound) {
				t.Fatal(key, err)
			}
		}
		if value, err := tx.Get(bucket, []byte("zero")); err != nil || len(value) != 0 {
			t.Fatal("empty value became missing", value, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put(nil, []byte("key"), nil) }); err == nil {
		t.Fatal("accepted empty bucket")
	}
}

func nativeStoredFixture(t *testing.T) ([]byte, uint64) {
	t.Helper()
	e := openNativeTest(t, SyncAlways)
	if err := e.Update(context.Background(), func(tx Tx) error {
		if err := tx.Put([]byte("b"), []byte("one"), []byte("1")); err != nil {
			return err
		}
		return tx.Put([]byte("b"), []byte("two"), []byte("2"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(e.directory, nativeFileName))
	if err != nil {
		t.Fatal(err)
	}
	return data, 1
}
func nativeOpenBytes(t *testing.T, data []byte) (*NativeEngine, error) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "metadata")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, nativeFileName), data, 0600); err != nil {
		t.Fatal(err)
	}
	e, err := OpenNative(dir, NativeOptions{SyncPolicy: SyncNever})
	if e != nil {
		t.Cleanup(func() { _ = e.Close() })
	}
	return e, err
}
func TestNativeRecoveryTailAndCorruptionBoundaries(t *testing.T) {
	data, _ := nativeStoredFixture(t)
	for _, cut := range []int{1, nativeFrameSize - 1, nativeFrameSize, nativeFrameSize + 5, len(data) - nativeHeaderSize - 1} {
		t.Run(fmt.Sprintf("incomplete-tail-%d", cut), func(t *testing.T) {
			e, err := nativeOpenBytes(t, data[:nativeHeaderSize+cut])
			if err != nil {
				t.Fatal(err)
			}
			if e.seq != 0 || e.root != nil {
				t.Fatal("partial transaction published")
			}
			info, err := os.Stat(filepath.Join(e.directory, nativeFileName))
			if err != nil || info.Size() != nativeHeaderSize {
				t.Fatal("tail not truncated", info, err)
			}
		})
	}
	for _, index := range []int{0, 8, 60, nativeHeaderSize + 24, len(data) - 1} {
		t.Run(fmt.Sprintf("corruption-%d", index), func(t *testing.T) {
			bad := bytes.Clone(data)
			bad[index] ^= 1
			if _, err := nativeOpenBytes(t, bad); err == nil {
				t.Fatal("accepted complete corrupt record")
			}
		})
	}
	bad := bytes.Clone(data)
	binary.BigEndian.PutUint64(bad[nativeHeaderSize+16:], 2)
	binary.BigEndian.PutUint32(bad[nativeHeaderSize+24:], crc32.Checksum(bad[nativeHeaderSize:nativeHeaderSize+24], nativeCRC))
	if _, err := nativeOpenBytes(t, bad); err == nil {
		t.Fatal("accepted sequence gap")
	}
	bad = bytes.Clone(data)
	binary.BigEndian.PutUint64(bad[nativeHeaderSize+8:], nativeMaxPayload+1)
	binary.BigEndian.PutUint32(bad[nativeHeaderSize+24:], crc32.Checksum(bad[nativeHeaderSize:nativeHeaderSize+24], nativeCRC))
	if _, err := nativeOpenBytes(t, bad); err == nil {
		t.Fatal("oversize record was treated as recoverable tail")
	}
}

type nativeFaultFile struct {
	nativeFile
	writeError  error
	syncError   error
	gateEntered chan struct{}
	gateRelease chan struct{}
	once        sync.Once
	syncCalls   chan struct{}
}

func (f *nativeFaultFile) Write(p []byte) (int, error) {
	if f.gateEntered != nil {
		f.once.Do(func() { close(f.gateEntered); <-f.gateRelease })
	}
	if f.writeError != nil {
		n, err := f.nativeFile.Write(p[:len(p)/2])
		if err != nil {
			return n, err
		}
		return n, f.writeError
	}
	return f.nativeFile.Write(p)
}
func (f *nativeFaultFile) Sync() error {
	if f.syncCalls != nil {
		select {
		case f.syncCalls <- struct{}{}:
		default:
		}
	}
	if f.syncError != nil {
		return f.syncError
	}
	return f.nativeFile.Sync()
}
func TestNativeReadersProgressDuringAppendAndStickyFailure(t *testing.T) {
	for _, phase := range []string{"append", "sync"} {
		t.Run(phase, func(t *testing.T) {
			e := openNativeTest(t, SyncAlways)
			ctx := context.Background()
			if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("b"), []byte("old"), []byte("value")) }); err != nil {
				t.Fatal(err)
			}
			failure := errors.New("injected IO failure")
			fault := &nativeFaultFile{nativeFile: e.file, gateEntered: make(chan struct{}), gateRelease: make(chan struct{})}
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(fault.gateRelease) }) }
			defer unblock()
			if phase == "append" {
				fault.writeError = failure
			} else {
				fault.syncError = failure
			}
			e.file = fault
			finished := make(chan error, 1)
			go func() {
				finished <- e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("b"), []byte("new"), []byte("new")) })
			}()
			select {
			case <-fault.gateEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("append did not enter")
			}
			read := make(chan error, 1)
			go func() {
				read <- e.View(ctx, func(tx ReadTx) error {
					if _, err := tx.Get([]byte("b"), []byte("new")); !errors.Is(err, ErrNotFound) {
						return errors.New("unaccepted state became visible")
					}
					_, err := tx.Get([]byte("b"), []byte("old"))
					return err
				})
			}()
			select {
			case err := <-read:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("reader blocked behind WAL I/O")
			}
			unblock()
			if err := <-finished; !errors.Is(err, failure) {
				t.Fatal(err)
			}
			if _, ok := nativeGet(e.root, string(append([]byte{0, 1, 'b'}, "new"...))); ok {
				t.Fatal("failed append published RAM")
			}
			for _, operation := range []func() error{func() error { return e.Update(ctx, func(Tx) error { return nil }) }, func() error { return e.Barrier(ctx) }, func() error { return e.Sync(ctx) }} {
				if err := operation(); !errors.Is(err, failure) {
					t.Fatal("lost sticky failure", err)
				}
			}
			if err := e.Close(); !errors.Is(err, failure) {
				t.Fatal("close lost failure", err)
			}
			// The lock and FD must be released even on failed Close. A short
			// append is trimmed; a sync failure has an uncertain complete frame.
			next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
			if err != nil {
				t.Fatal("failed close leaked ownership", err)
			}
			_ = next.Close()
		})
	}
}

func TestNativeIntervalSyncAndOwnership(t *testing.T) {
	e, err := OpenNative(filepath.Join(t.TempDir(), "metadata"), NativeOptions{SyncPolicy: SyncInterval, SyncInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := OpenNative(e.directory, NativeOptions{}); err == nil {
		t.Fatal("second owner opened same database")
	}
	calls := make(chan struct{}, 16)
	e.writer.Lock()
	e.file = &nativeFaultFile{nativeFile: e.file, syncCalls: calls}
	e.writer.Unlock()
	if err := e.Update(context.Background(), func(tx Tx) error { return tx.Put([]byte("b"), []byte("only-write"), []byte("value")) }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-calls:
	case <-time.After(2 * time.Second):
		t.Fatal("idle last write was never periodically synced")
	}
	foreign := t.TempDir()
	if err := os.WriteFile(filepath.Join(foreign, "unrelated"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenNative(foreign, NativeOptions{}); err == nil {
		t.Fatal("opened unknown nonempty directory")
	}
	entries, _ := os.ReadDir(foreign)
	if len(entries) != 1 || entries[0].Name() != "unrelated" {
		t.Fatal("foreign directory changed", entries)
	}
}

func TestNativeCheckpointBoundaryAndReaderProgress(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	if err := e.Compact(ctx); err != nil {
		t.Fatal("empty checkpoint", err)
	}
	if err := e.Update(ctx, func(tx Tx) error {
		for i := 0; i < 700; i++ {
			if err := tx.Put([]byte("b"), []byte(fmt.Sprintf("%04d", i)), []byte("value")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	original := e.syncDirectory
	e.syncDirectory = func(path string) error { close(entered); <-release; return original(path) }
	finished := make(chan error, 1)
	go func() { finished <- e.Compact(ctx) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("checkpoint publication not reached")
	}
	read := make(chan error, 1)
	go func() {
		read <- e.View(ctx, func(tx ReadTx) error {
			v, err := tx.Get([]byte("b"), []byte("0699"))
			if err == nil && string(v) != "value" {
				return errors.New("bad value")
			}
			return err
		})
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reader blocked on checkpoint directory sync")
	}
	unblock()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(e.directory, nativeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if binary.BigEndian.Uint64(data[24:32]) != 3 {
		t.Fatal("checkpoint was not split into bounded batches")
	}
	if _, err := nativeOpenBytes(t, data[:len(data)-1]); err == nil {
		t.Fatal("truncated checkpoint accepted as WAL tail")
	}
	valid, err := nativeOpenBytes(t, data)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	if err := valid.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte("b"), nil, func(k, _ []byte) error { keys = append(keys, string(k)); return nil })
	}); err != nil || len(keys) != 700 || !sort.StringsAreSorted(keys) {
		t.Fatal("checkpoint recovery", len(keys), err)
	}
}

func TestNativeCheckpointFailurePoisonsAndReleases(t *testing.T) {
	for _, phase := range []string{"rename", "directory-sync"} {
		t.Run(phase, func(t *testing.T) {
			e := openNativeTest(t, SyncNever)
			ctx := context.Background()
			if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("b"), []byte("key"), []byte("value")) }); err != nil {
				t.Fatal(err)
			}
			failure := errors.New("injected checkpoint failure")
			if phase == "rename" {
				e.rename = func(string, string) error { return failure }
			} else {
				e.syncDirectory = func(string) error { return failure }
			}
			if err := e.Compact(ctx); !errors.Is(err, failure) {
				t.Fatal(err)
			}
			if err := e.Barrier(ctx); !errors.Is(err, failure) {
				t.Fatal("checkpoint failure not sticky", err)
			}
			if err := e.Close(); !errors.Is(err, failure) {
				t.Fatal("close lost checkpoint failure", err)
			}
			next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
			if err != nil {
				t.Fatal("checkpoint leaked ownership", err)
			}
			defer next.Close()
			if err := next.View(ctx, func(tx ReadTx) error {
				value, err := tx.Get([]byte("b"), []byte("key"))
				if err == nil && string(value) != "value" {
					return errors.New("bad checkpoint value")
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
