package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"
)

func nativeOverwriteModel(count int) map[string]string {
	values := make(map[string]string, count)
	for i := 0; i < count; i++ {
		values[fmt.Sprintf("k%03d", i)] = fmt.Sprintf("old-%03d", i)
	}
	return values
}

func nativeOverwriteCopy(values map[string]string) map[string]string {
	copy := make(map[string]string, len(values))
	for key, value := range values {
		copy[key] = value
	}
	return copy
}

func nativeOverwriteCheck(tx ReadTx, bucket string, want map[string]string) error {
	keys := make([]string, 0, len(want))
	for key, value := range want {
		got, err := tx.Get([]byte(bucket), []byte(key))
		if err != nil || string(got) != value {
			return fmt.Errorf("Get %s/%s: got %q, %v; want %q", bucket, key, got, err, value)
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	index := 0
	err := tx.(RangeReadTx).Range([]byte(bucket), nil, nil, func(key, value []byte) (bool, error) {
		if index >= len(keys) || string(key) != keys[index] || string(value) != want[string(key)] {
			return false, fmt.Errorf("Range %s item %d: unexpected %q=%q", bucket, index, key, value)
		}
		index++
		return true, nil
	})
	if err == nil && index != len(keys) {
		err = fmt.Errorf("Range %s: got %d records, want %d", bucket, index, len(keys))
	}
	return err
}

func nativeOverwriteSeed(t *testing.T, e *NativeEngine, bucket string, values map[string]string) {
	t.Helper()
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if err := e.Update(context.Background(), func(tx Tx) error {
		for _, key := range keys {
			if err := tx.Put([]byte(bucket), []byte(key), []byte(values[key])); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Awaiting an Update inside a View must not require that View to finish first.
// The bounded wait releases the View on failure, allowing cleanup to join the
// writer instead of turning a reader/writer deadlock into a leaked goroutine.
func nativeOverwriteStart(t *testing.T, e *NativeEngine, fn func(Tx) error, release func()) func() error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- e.Update(context.Background(), fn) }()
	joined := false
	t.Cleanup(func() {
		if release != nil {
			release()
		}
		if !joined {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("overwrite Update did not join after releasing its gates/View")
			}
		}
	})
	return func() error {
		select {
		case err := <-done:
			joined = true
			return err
		case <-time.After(3 * time.Second):
			return errors.New("overwrite Update blocked while its caller held a View")
		}
	}
}

func nativeOverwriteReopen(t *testing.T, e *NativeEngine, bucket string, want map[string]string) {
	t.Helper()
	ctx := context.Background()
	if err := e.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if err := next.View(ctx, func(tx ReadTx) error { return nativeOverwriteCheck(tx, bucket, want) }); err != nil {
		t.Fatal("fresh overwrite state:", err)
	}
}

func TestNativeOverwriteViewAcrossPublications(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	old := nativeOverwriteModel(128)
	nativeOverwriteSeed(t, e, "b", old)
	first, final := nativeOverwriteCopy(old), nativeOverwriteCopy(old)
	first["k000"] = "first-left"
	final["k000"], final["k127"] = "second-left", "second-right"
	fault := &nativeFaultFile{nativeFile: e.file, gateEntered: make(chan struct{}), gateRelease: make(chan struct{})}
	e.file = fault
	var once sync.Once
	release := func() { once.Do(func() { close(fault.gateRelease) }) }
	finishFirst := nativeOverwriteStart(t, e, func(tx Tx) error {
		return tx.Put([]byte("b"), []byte("k000"), []byte(first["k000"]))
	}, release)
	nativeQueueWait(t, fault.gateEntered, "overwrite did not reach the WAL gate")
	if err := e.View(ctx, func(oldView ReadTx) error {
		if err := nativeOverwriteCheck(oldView, "b", old); err != nil {
			return err
		}
		// This View begins during WAL I/O, after preparation. Its pin must
		// still exclude destructive publication of that prepared attempt.
		release()
		if err := finishFirst(); err != nil {
			return err
		}
		if err := e.View(ctx, func(tx ReadTx) error { return nativeOverwriteCheck(tx, "b", first) }); err != nil {
			return err
		}
		// The first publication changed the opposite side of this tree. An
		// older View still protects subtrees shared with the current root.
		finishSecond := nativeOverwriteStart(t, e, func(tx Tx) error {
			if err := tx.Put([]byte("b"), []byte("k127"), []byte(final["k127"])); err != nil {
				return err
			}
			return tx.Put([]byte("b"), []byte("k000"), []byte(final["k000"]))
		}, nil)
		if err := finishSecond(); err != nil {
			return err
		}
		if err := nativeOverwriteCheck(oldView, "b", old); err != nil {
			return fmt.Errorf("old View across two publications: %w", err)
		}
		return e.View(ctx, func(tx ReadTx) error { return nativeOverwriteCheck(tx, "b", final) })
	}); err != nil {
		t.Fatal(err)
	}
	nativeOverwriteReopen(t, e, "b", final)
}

func TestNativeOverwriteViewExit(t *testing.T) {
	for _, exit := range []string{"error", "panic"} {
		t.Run(exit, func(t *testing.T) {
			e := openNativeTest(t, SyncNever)
			want := nativeOverwriteModel(8)
			nativeOverwriteSeed(t, e, "b", want)
			sentinel := errors.New("View exit")
			if exit == "error" {
				if err := e.View(context.Background(), func(tx ReadTx) error {
					if err := nativeOverwriteCheck(tx, "b", want); err != nil {
						return err
					}
					return sentinel
				}); !errors.Is(err, sentinel) {
					t.Fatal("View error:", err)
				}
			} else {
				func() {
					defer func() {
						if got := recover(); got != sentinel {
							t.Fatalf("View panic: got %v, want %v", got, sentinel)
						}
					}()
					_ = e.View(context.Background(), func(ReadTx) error { panic(sentinel) })
				}()
			}
			want["k000"] = "after-" + exit
			if err := nativeOverwriteStart(t, e, func(tx Tx) error {
				return tx.Put([]byte("b"), []byte("k000"), []byte(want["k000"]))
			}, nil)(); err != nil {
				t.Fatal(err)
			}
			nativeOverwriteReopen(t, e, "b", want)
		})
	}
}

func TestNativeOverwritePointAndIterationContract(t *testing.T) {
	t.Run("callbacks-and-owned-input", func(t *testing.T) {
		e := openNativeTest(t, SyncNever)
		ctx := context.Background()
		want := nativeOverwriteModel(4)
		want["owned"], want["empty"] = "before", "before"
		nativeOverwriteSeed(t, e, "b", want)
		fault := &nativeFaultFile{nativeFile: e.file, gateEntered: make(chan struct{}), gateRelease: make(chan struct{})}
		e.file = fault
		unblockWriter := nativeQueueBlockedWriter(t, e)
		defer unblockWriter()
		var once sync.Once
		release := func() { once.Do(func() { close(fault.gateRelease) }) }
		t.Cleanup(release)
		key, value := []byte("owned"), []byte("owned-original")
		callbacks := []func(Tx) error{
			func(tx Tx) error {
				if err := tx.Put([]byte("b"), key, value); err != nil {
					return err
				}
				return tx.Put([]byte("b"), []byte("k000"), []byte("first"))
			},
			func(tx Tx) error {
				got, err := tx.Get([]byte("b"), []byte("k000"))
				if err != nil || string(got) != "first" {
					return fmt.Errorf("prior callback: %q, %v", got, err)
				}
				got[0] = 'X'
				if again, err := tx.Get([]byte("b"), []byte("k000")); err != nil || string(again) != "first" {
					return fmt.Errorf("Get borrowed overlay value: %q, %v", again, err)
				}
				return tx.Put([]byte("b"), []byte("k000"), nil)
			},
			func(tx Tx) error {
				if got, err := tx.Get([]byte("b"), []byte("k000")); err != nil || len(got) != 0 {
					return fmt.Errorf("empty prior value: %q, %v", got, err)
				}
				if err := tx.Put([]byte("b"), []byte("k000"), []byte("final")); err != nil {
					return err
				}
				return tx.Put([]byte("b"), []byte("empty"), []byte{})
			},
		}
		for _, fn := range callbacks {
			if err := e.UpdateAsync(ctx, fn); err != nil {
				t.Fatal(err)
			}
		}
		unblockWriter()
		nativeQueueWait(t, fault.gateEntered, "owned-input batch did not reach WAL")
		// The callback borrowing key/value returned before Write. Its inputs
		// may be reclaimed before WAL acceptance and publication complete.
		copy(key, []byte("xxxxx"))
		copy(value, bytes.Repeat([]byte{'X'}, len(value)))
		release()
		if err := e.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		want["owned"], want["k000"], want["empty"] = "owned-original", "final", ""
		nativeOverwriteReopen(t, e, "b", want)
	})

	t.Run("large-point-get", func(t *testing.T) {
		e := openNativeTest(t, SyncNever)
		want := nativeOverwriteModel(20)
		nativeOverwriteSeed(t, e, "b", want)
		if err := e.Update(context.Background(), func(tx Tx) error {
			for i := 0; i < 17; i++ {
				if err := tx.Put([]byte("b"), []byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("point-%03d", i))); err != nil {
					return err
				}
			}
			got, err := tx.Get([]byte("b"), []byte("k016"))
			if err != nil || string(got) != "point-016" {
				return fmt.Errorf("large point Get: %q, %v", got, err)
			}
			got[0] = 'X'
			if again, err := tx.Get([]byte("b"), []byte("k016")); err != nil || string(again) != "point-016" {
				return fmt.Errorf("large point Get borrowed value: %q, %v", again, err)
			}
			if err := tx.Put([]byte("b"), []byte("k016"), []byte("latest")); err != nil {
				return err
			}
			if latest, err := tx.Get([]byte("b"), []byte("k016")); err != nil || string(latest) != "latest" {
				return fmt.Errorf("large point overwrite: %q, %v", latest, err)
			}
			if unchanged, err := tx.Get([]byte("b"), []byte("k017")); err != nil || string(unchanged) != "old-017" {
				return fmt.Errorf("large point unchanged key: %q, %v", unchanged, err)
			}
			if err := tx.Put([]byte("b"), []byte("k003"), nil); err != nil {
				return err
			}
			if empty, err := tx.Get([]byte("b"), []byte("k003")); err != nil || len(empty) != 0 {
				return fmt.Errorf("large point empty value: %q, %v", empty, err)
			}
			if _, err := tx.Get([]byte("b"), []byte("missing")); !errors.Is(err, ErrNotFound) {
				return fmt.Errorf("large point missing key: %v", err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 17; i++ {
			want[fmt.Sprintf("k%03d", i)] = fmt.Sprintf("point-%03d", i)
		}
		want["k016"], want["k003"] = "latest", ""
		nativeOverwriteReopen(t, e, "b", want)
	})

	for _, method := range []string{"range", "foreach", "buckets"} {
		t.Run(method+"-nested-write", func(t *testing.T) {
			e := openNativeTest(t, SyncNever)
			before := nativeOverwriteModel(5)
			nativeOverwriteSeed(t, e, "a", before)
			nativeOverwriteSeed(t, e, "b", before)
			before["k000"] = "before-5"
			final := nativeOverwriteCopy(before)
			delete(final, "k003")
			final["k004"], final["k999"] = "nested", "inserted"
			if err := e.Update(context.Background(), func(tx Tx) error {
				for i := 0; i < 6; i++ {
					if err := tx.Put([]byte("a"), []byte("k000"), []byte(fmt.Sprintf("before-%d", i))); err != nil {
						return err
					}
				}
				mutated := false
				nested := func() error {
					if mutated {
						return nil
					}
					mutated = true
					seen := make(map[string]string)
					err := tx.(RangeReadTx).Range([]byte("a"), nil, nil, func(key, value []byte) (bool, error) {
						seen[string(key)] = string(value)
						if len(seen) != 1 {
							return true, nil
						}
						if err := tx.Put([]byte("a"), []byte("k004"), []byte("nested")); err != nil {
							return false, err
						}
						if err := tx.Delete([]byte("a"), []byte("k003")); err != nil {
							return false, err
						}
						if err := tx.Put([]byte("a"), []byte("k999"), []byte("inserted")); err != nil {
							return false, err
						}
						for key := range before {
							if err := tx.Delete([]byte("b"), []byte(key)); err != nil {
								return false, err
							}
						}
						return true, tx.Put([]byte("c"), []byte("new"), []byte("new"))
					})
					if err == nil && !nativeOverwriteEqual(seen, before) {
						err = fmt.Errorf("nested Range changed: got %v, want %v", seen, before)
					}
					return err
				}
				if method == "buckets" {
					var buckets []string
					if err := tx.(BucketReadTx).Buckets(func(bucket []byte) error {
						buckets = append(buckets, string(bucket))
						return nested()
					}); err != nil {
						return err
					}
					if len(buckets) != 2 || buckets[0] != "a" || buckets[1] != "b" {
						return fmt.Errorf("Buckets changed during nested writes: %q", buckets)
					}
					return nil
				}
				seen := make(map[string]string)
				visit := func(key, value []byte) error {
					seen[string(key)] = string(value)
					return nested()
				}
				var err error
				if method == "range" {
					err = tx.(RangeReadTx).Range([]byte("a"), nil, nil, func(k, v []byte) (bool, error) { return true, visit(k, v) })
				} else {
					err = tx.ForEach([]byte("a"), nil, visit)
				}
				if err == nil && !nativeOverwriteEqual(seen, before) {
					err = fmt.Errorf("outer %s changed: got %v, want %v", method, seen, before)
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
			check := func(tx ReadTx) error {
				for bucket, want := range map[string]map[string]string{"a": final, "b": {}, "c": {"new": "new"}} {
					if err := nativeOverwriteCheck(tx, bucket, want); err != nil {
						return err
					}
				}
				return nil
			}
			if err := e.View(context.Background(), check); err != nil {
				t.Fatal(err)
			}
			if err := e.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close()
			if err := next.View(context.Background(), check); err != nil {
				t.Fatal("fresh nested iteration:", err)
			}
		})
	}

	for _, count := range []int{256, 257, 300} {
		t.Run(fmt.Sprintf("writes-%d", count), func(t *testing.T) {
			e := openNativeTest(t, SyncNever)
			want := nativeOverwriteModel(320)
			nativeOverwriteSeed(t, e, "b", want)
			if err := e.Update(context.Background(), func(tx Tx) error {
				for i := 0; i < count; i++ {
					key, value := fmt.Sprintf("k%03d", i), fmt.Sprintf("point-%03d", i)
					if err := tx.Put([]byte("b"), []byte(key), []byte(value)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < count; i++ {
				want[fmt.Sprintf("k%03d", i)] = fmt.Sprintf("point-%03d", i)
			}
			if err := e.View(context.Background(), func(tx ReadTx) error { return nativeOverwriteCheck(tx, "b", want) }); err != nil {
				t.Fatal(err)
			}
			nativeOverwriteReopen(t, e, "b", want)
		})
	}
}

func nativeOverwriteEqual(got, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for key, value := range want {
		if other, ok := got[key]; !ok || other != value {
			return false
		}
	}
	return true
}

func TestNativeOverwriteFailedSyncKeepsHeldView(t *testing.T) {
	e := openNativeTest(t, SyncAlways)
	ctx := context.Background()
	old := nativeOverwriteModel(16)
	nativeOverwriteSeed(t, e, "b", old)
	failure := errors.New("overwrite Sync failed")
	fault := &nativeFaultFile{nativeFile: e.file, syncError: failure, gateEntered: make(chan struct{}), gateRelease: make(chan struct{})}
	e.file = fault
	var once sync.Once
	release := func() { once.Do(func() { close(fault.gateRelease) }) }
	finish := nativeOverwriteStart(t, e, func(tx Tx) error {
		for key := range old {
			if err := tx.Put([]byte("b"), []byte(key), []byte("unacknowledged")); err != nil {
				return err
			}
		}
		return nil
	}, release)
	nativeQueueWait(t, fault.gateEntered, "failing overwrite did not reach WAL")
	if err := e.View(ctx, func(tx ReadTx) error {
		if err := nativeOverwriteCheck(tx, "b", old); err != nil {
			return err
		}
		release()
		if err := finish(); !errors.Is(err, failure) {
			return fmt.Errorf("Update after failed Sync: %v", err)
		}
		return nativeOverwriteCheck(tx, "b", old)
	}); err != nil {
		t.Fatal("View changed across failed Sync:", err)
	}
	if err := e.Sync(ctx); !errors.Is(err, failure) {
		t.Fatal("failed Sync was not sticky:", err)
	}
	if err := e.Close(); !errors.Is(err, failure) {
		t.Fatal("Close lost sticky failure:", err)
	}
	// A complete but unacknowledged frame may replay. Failure keeps the live
	// RAM snapshot old; it does not promise rollback of complete WAL records.
	next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	want := nativeOverwriteCopy(old)
	for key := range want {
		want[key] = "unacknowledged"
	}
	if err := next.View(ctx, func(tx ReadTx) error { return nativeOverwriteCheck(tx, "b", want) }); err != nil {
		t.Fatal("replayed complete frame:", err)
	}
}
