package meta

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
)

func TestNativePutCompareBinaryKeysAndFrozenViews(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	bucket := []byte{'b', 0, 0x7f, 0x80, 0xff}
	long := strings.Repeat("p", 240)
	keys := []string{"m", "\x80", "\x00", "\xff", "\x7f", "a", "a\x00", "a\x7f", "a\x80", "a\xff", "ab", "aa", long, long + "a", long + "z"}
	old := make(map[string]string, len(keys))
	for i, key := range keys {
		old[key] = fmt.Sprintf("seed-%d", i)
	}
	old["m"] = "same-content-replaced"
	copyModel := func(source map[string]string) map[string]string {
		result := make(map[string]string, len(source))
		for key, value := range source {
			result[key] = value
		}
		return result
	}
	// Expectations own their strings; never derive them from tree values or
	// borrowed ForEach buffers. Byte ordering is independent of insertion order.
	check := func(tx ReadTx, want map[string]string, visit func() error) error {
		ordered := make([]string, 0, len(want))
		for key := range want {
			ordered = append(ordered, key)
		}
		sort.Slice(ordered, func(i, j int) bool { return bytes.Compare([]byte(ordered[i]), []byte(ordered[j])) < 0 })
		index := 0
		err := tx.ForEach(bucket, nil, func(key, value []byte) error {
			if index >= len(ordered) || !bytes.Equal(key, []byte(ordered[index])) || !bytes.Equal(value, []byte(want[ordered[index]])) {
				return fmt.Errorf("record %d differs: key=%x value=%q", index, key, value)
			}
			if visit != nil {
				if err := visit(); err != nil {
					return err
				}
			}
			index++
			return nil
		})
		if err == nil && index != len(ordered) {
			err = fmt.Errorf("record count %d, want %d", index, len(ordered))
		}
		return err
	}
	if err := e.Update(ctx, func(tx Tx) error {
		for i, key := range keys {
			if err := tx.Put(bucket, []byte(key), []byte(fmt.Sprintf("seed-%d", i))); err != nil {
				return err
			}
		}
		// Separate backing, equal bytes: replace instead of adding a record.
		return tx.Put(bucket, append([]byte(nil), []byte("m")...), []byte(old["m"]))
	}); err != nil {
		t.Fatal(err)
	}
	next := copyModel(old)
	for i, key := range keys[:7] {
		next[key] = fmt.Sprintf("published-%d", i)
	}
	next["\x00\x00"] = "new-short-prefix"
	frozen := copyModel(next)
	for i, key := range keys[:5] {
		frozen[key] = fmt.Sprintf("before-iteration-%d", i)
	}
	final := copyModel(frozen)
	final["ab"], final["\x01"] = "inside-5", "inserted-during-iteration"
	if err := e.View(ctx, func(oldView ReadTx) error {
		if err := check(oldView, old, nil); err != nil {
			return err
		}
		if err := e.Update(ctx, func(tx Tx) error {
			for _, key := range keys[:7] {
				if err := tx.Put(bucket, []byte(key), []byte(next[key])); err != nil {
					return err
				}
			}
			return tx.Put(bucket, []byte("\x00\x00"), []byte(next["\x00\x00"]))
		}); err != nil {
			return err
		}
		if err := e.View(ctx, func(tx ReadTx) error { return check(tx, next, nil) }); err != nil {
			return err
		}
		if err := e.Update(ctx, func(tx Tx) error {
			// More than four writes activate private ownership before ForEach;
			// its callback then crosses that boundary again after iterator freeze.
			for _, key := range keys[:5] {
				if err := tx.Put(bucket, []byte(key), []byte(frozen[key])); err != nil {
					return err
				}
			}
			first := true
			return check(tx, frozen, func() error {
				if !first {
					return nil
				}
				first = false
				for i := 0; i < 6; i++ {
					if err := tx.Put(bucket, []byte("ab"), []byte(fmt.Sprintf("inside-%d", i))); err != nil {
						return err
					}
				}
				return tx.Put(bucket, []byte("\x01"), []byte(final["\x01"]))
			})
		}); err != nil {
			return err
		}
		return check(oldView, old, nil)
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.View(ctx, func(tx ReadTx) error { return check(tx, final, nil) }); err != nil {
		t.Fatal(err)
	}
}
