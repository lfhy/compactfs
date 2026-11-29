package raftstore

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

func TestVisitLogsOwnsDecodedRecordsAndStopsOnCallbackError(t *testing.T) {
	store := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	for _, index := range []uint64{1, 1 << 40, 1<<40 + 1} {
		if err := store.StoreLog(logEntry(index, 1, "owned")); err != nil {
			t.Fatal(err)
		}
	}
	var saved []*raft.Log
	if err := store.VisitLogs(func(log *raft.Log) error { saved = append(saved, log); return nil }); err != nil {
		t.Fatal(err)
	}
	if got := []uint64{saved[0].Index, saved[1].Index, saved[2].Index}; !reflect.DeepEqual(got, []uint64{1, 1 << 40, 1<<40 + 1}) {
		t.Fatalf("indices=%v", got)
	}
	if saved[0] == saved[1] || saved[1] == saved[2] {
		t.Fatal("visitor reused a decoded record")
	}
	saved[0].Data[0] = 'X'
	saved[0].Extensions[0] = 'Y'
	if string(saved[1].Data) != "owned" || string(saved[1].Extensions) != "x" {
		t.Fatal("records share decoded backing storage")
	}
	var durable raft.Log
	if err := store.GetLog(1, &durable); err != nil {
		t.Fatal(err)
	}
	if string(durable.Data) != "owned" || string(durable.Extensions) != "x" {
		t.Fatal("visitor can mutate persisted bytes")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	err := store.VisitLogs(func(*raft.Log) error { calls++; cancel(); return ctx.Err() })
	if err != context.Canceled || calls != 1 {
		t.Fatalf("callback cancellation err=%v calls=%d", err, calls)
	}
}

func TestVisitLogsRejectsCorruptRecordsAndReleasesReadTransaction(t *testing.T) {
	cases := []struct {
		name   string
		key    []byte
		value  []byte
		bucket bool
	}{
		{"short-key", []byte{1}, []byte(`{}`), false},
		{"zero-index", logKey(0), []byte(`{"Index":0}`), false},
		{"invalid-json", logKey(1), []byte(`bad-json`), false},
		{"mismatched-index", logKey(1), []byte(`{"Index":2}`), false},
		{"nested-bucket", logKey(1), nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
			if err := store.DB().Update(func(tx *bolt.Tx) error {
				if tc.bucket {
					_, err := tx.Bucket(logsBucket).CreateBucket(tc.key)
					return err
				}
				return tx.Bucket(logsBucket).Put(tc.key, tc.value)
			}); err != nil {
				t.Fatal(err)
			}
			calls := 0
			if err := store.VisitLogs(func(*raft.Log) error { calls++; return nil }); err == nil || errors.Is(err, raft.ErrLogNotFound) || calls != 0 {
				t.Fatalf("err=%v calls=%d", err, calls)
			}
			// Successful replacement proves the failed visitor left no owned read Tx.
			if err := store.DB().Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(logsBucket)
				if tc.bucket {
					return b.DeleteBucket(tc.key)
				}
				return b.Delete(tc.key)
			}); err != nil {
				t.Fatal(err)
			}
			if err := store.StoreLog(logEntry(1, 1, "after-error")); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestVisitLogsEmptyNilAndClosed(t *testing.T) {
	store := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	if err := store.VisitLogs(func(*raft.Log) error { t.Fatal("empty visitor called"); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := store.VisitLogs(nil); err == nil {
		t.Fatal("nil visitor accepted")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.VisitLogs(func(*raft.Log) error { return nil }); !errors.Is(err, errClosed) {
		t.Fatalf("closed err=%v", err)
	}
}

func TestVisitLogsPreservesDecodeError(t *testing.T) {
	store := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	if err := store.DB().Update(func(tx *bolt.Tx) error { return tx.Bucket(logsBucket).Put(logKey(1), []byte(`{"Index":`)) }); err != nil {
		t.Fatal(err)
	}
	err := store.VisitLogs(func(*raft.Log) error { return nil })
	var syntax *json.SyntaxError
	if !errors.As(err, &syntax) {
		t.Fatalf("decode cause lost: %v", err)
	}
}
