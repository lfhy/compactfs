package meta

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// Exercise callbacks which overwrite every byte they receive. The reuse allowed
// by Range's borrowed lifetime must never reach the immutable tree or a nested
// Range invocation, including when buffers grow, shrink and contain empty data.
func TestNativeRangeScratchOwnershipAndNestedCalls(t *testing.T) {
	bucket := []byte{'b', 0, 255}
	values := map[string][]byte{
		"a":                            []byte("short"),
		"b" + strings.Repeat("x", 513): bytes.Repeat([]byte{0, 255, 3}, 4096),
		"c":                            nil,
		"d/slash":                      {},
		"e\xff":                        []byte("last"),
	}
	var root *nativeNode
	var wantKeys []string
	for key, value := range values {
		encoded, err := nativeKey(bucket, []byte(key))
		if err != nil {
			t.Fatal(err)
		}
		root = nativePut(root, encoded, bytes.Clone(value))
		wantKeys = append(wantKeys, key)
	}
	sort.Strings(wantKeys)
	tx := nativeReadTx{root: root, ctx: context.Background()}
	var gotKeys []string
	if err := tx.Range(bucket, nil, nil, func(key, value []byte) (bool, error) {
		name := string(key)
		gotKeys = append(gotKeys, name)
		if !bytes.Equal(value, values[name]) {
			t.Fatalf("value before nested range for %q: %x", name, value)
		}
		// This inner call deliberately uses different key/value lengths and
		// overwrites them all before returning to the outer callback.
		innerCount := 0
		if err := tx.Range(bucket, nil, nil, func(innerKey, innerValue []byte) (bool, error) {
			innerCount++
			for i := range innerKey {
				innerKey[i] ^= 255
			}
			for i := range innerValue {
				innerValue[i] ^= 255
			}
			return true, nil
		}); err != nil {
			return false, err
		}
		if innerCount != len(values) || string(key) != name || !bytes.Equal(value, values[name]) {
			t.Fatalf("nested scratch changed outer callback for %q", name)
		}
		for i := range key {
			key[i] = 0
		}
		for i := range value {
			value[i] ^= 127
		}
		original, err := tx.Get(bucket, []byte(name))
		if err != nil || !bytes.Equal(original, values[name]) {
			t.Fatalf("range callback changed immutable value for %q: %x %v", name, original, err)
		}
		if len(original) > 0 {
			original[0] ^= 255
			another, err := tx.Get(bucket, []byte(name))
			if err != nil || !bytes.Equal(another, values[name]) {
				t.Fatalf("Get lost owned return for %q", name)
			}
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotKeys, wantKeys) {
		t.Fatalf("range keys=%q want=%q", gotKeys, wantKeys)
	}
	// All original values and empty-vs-missing distinction survive every callback.
	for key, want := range values {
		got, err := tx.Get(bucket, []byte(key))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("value after full range for %q: %x %v", key, got, err)
		}
	}
}

func TestNativeRangeScratchCursorStopsAndCancellation(t *testing.T) {
	bucket := []byte{255, '/', 0}
	var root *nativeNode
	for _, name := range []string{"a", "a/", "a\xff", "b"} {
		key, err := nativeKey(bucket, []byte(name))
		if err != nil {
			t.Fatal(err)
		}
		root = nativePut(root, key, []byte(name))
	}
	for _, test := range []struct {
		name, prefix, after string
		want                []string
	}{
		{"equal", "a", "a", []string{"a/", "a\xff"}},
		{"later", "a", "a/", []string{"a\xff"}},
		{"earlier", "a", "0", []string{"a", "a/", "a\xff"}},
		{"outside", "a", "b", nil},
		{"missing", "z", "", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			var got []string
			tx := nativeReadTx{root: root, ctx: context.Background()}
			if err := tx.Range(bucket, []byte(test.prefix), []byte(test.after), func(k, _ []byte) (bool, error) {
				got = append(got, string(k))
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("keys=%q want=%q", got, test.want)
			}
		})
	}
	tx := nativeReadTx{root: root, ctx: context.Background()}
	calls := 0
	if err := tx.Range(bucket, nil, nil, func(_, _ []byte) (bool, error) {
		calls++
		return false, nil
	}); err != nil || calls != 1 {
		t.Fatalf("stop callback: calls=%d err=%v", calls, err)
	}
	failed := errors.New("range callback failed")
	if err := tx.Range(bucket, nil, nil, func(_, _ []byte) (bool, error) { return false, failed }); !errors.Is(err, failed) {
		t.Fatalf("callback failure=%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	tx.ctx = ctx
	calls = 0
	if err := tx.Range(bucket, nil, nil, func(_, _ []byte) (bool, error) {
		calls++
		cancel()
		return true, nil
	}); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("cancel after callback: calls=%d err=%v", calls, err)
	}
}

func TestNativeKeyEncodingOwnershipAndBoundaries(t *testing.T) {
	bucket, key := []byte{'b', 0, 255}, []byte{'k', '/', 255}
	encoded, err := nativeKey(bucket, key)
	if err != nil {
		t.Fatal(err)
	}
	want := string([]byte{0, 3, 'b', 0, 255, 'k', '/', 255})
	bucket[0], key[0] = 'X', 'Y'
	if encoded != want {
		t.Fatal("encoded string borrowed caller input")
	}
	gotBucket, gotKey, err := nativeSplitKey(encoded)
	if err != nil || !bytes.Equal(gotBucket, []byte{'b', 0, 255}) || !bytes.Equal(gotKey, []byte{'k', '/', 255}) {
		t.Fatalf("split=%x %x %v", gotBucket, gotKey, err)
	}
	gotBucket[0], gotKey[0] = 'A', 'B'
	if encoded != want {
		t.Fatal("split returned mutable access to encoded string")
	}
	prefix, err := nativeBucketPrefix([]byte{'p', 0, 255})
	if err != nil || !bytes.Equal(prefix, []byte{0, 3, 'p', 0, 255}) {
		t.Fatalf("bucket prefix=%x %v", prefix, err)
	}
	maxBucket, maxKey := make([]byte, 65535), make([]byte, nativeMaxKey)
	limit, err := nativeKey(maxBucket, maxKey)
	if err != nil {
		t.Fatal(err)
	}
	if end, err := nativeKeyBoundary(limit); err != nil || end != 2+len(maxBucket) {
		t.Fatalf("max key boundary=%d %v", end, err)
	}
	for _, test := range []struct{ bucket, key []byte }{
		{nil, []byte("key")}, {make([]byte, 65536), []byte("key")},
		{[]byte("bucket"), nil}, {[]byte("bucket"), make([]byte, nativeMaxKey+1)},
	} {
		if _, err := nativeKey(test.bucket, test.key); err == nil {
			t.Fatalf("invalid key accepted: bucket=%d key=%d", len(test.bucket), len(test.key))
		}
	}
	for _, invalid := range []string{"", "\x00", "\x00\x00k", "\x00\x02a", "\x00\x01b", "\x00\x01b" + strings.Repeat("x", nativeMaxKey+1)} {
		if _, err := nativeKeyBoundary(invalid); err == nil {
			t.Fatalf("invalid encoded key accepted: %d bytes", len(invalid))
		}
	}
}

func TestNativeCanceledMutationDoesNotPrepareChanges(t *testing.T) {
	bucket, key := []byte("bucket"), []byte("key")
	encoded, err := nativeKey(bucket, key)
	if err != nil {
		t.Fatal(err)
	}
	root := nativePut(nil, encoded, []byte("original"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, operation := range []string{"put", "delete"} {
		t.Run(operation, func(t *testing.T) {
			tx := &nativeWriteTx{nativeReadTx: nativeReadTx{root: root, ctx: ctx}, bytes: 4}
			var err error
			if operation == "put" {
				err = tx.Put(bucket, key, []byte("replacement"))
			} else {
				err = tx.Delete(bucket, key)
			}
			if !errors.Is(err, context.Canceled) || tx.root != root || len(tx.ops) != 0 || tx.bytes != 4 {
				t.Fatalf("canceled mutation prepared state: err=%v ops=%d bytes=%d", err, len(tx.ops), tx.bytes)
			}
		})
	}
}
