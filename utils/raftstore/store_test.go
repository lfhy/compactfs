package raftstore

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func openTest(t *testing.T, path string) *Store {
	t.Helper()
	store, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func logEntry(index, term uint64, data string) *raft.Log {
	return &raft.Log{
		Index:      index,
		Term:       term,
		Type:       raft.LogCommand,
		Data:       []byte(data),
		Extensions: []byte("x"),
		AppendedAt: time.Unix(0, int64(index)).UTC(),
	}
}

func TestLogRoundTripAndBounds(t *testing.T) {
	store := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	if first, err := store.FirstIndex(); err != nil || first != 0 {
		t.Fatalf("empty first=%d err=%v", first, err)
	}
	if last, err := store.LastIndex(); err != nil || last != 0 {
		t.Fatalf("empty last=%d err=%v", last, err)
	}
	if err := store.GetLog(1, &raft.Log{}); !errors.Is(err, raft.ErrLogNotFound) {
		t.Fatalf("missing log err=%v", err)
	}

	if err := store.StoreLog(logEntry(1, 1, "one")); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreLogs([]*raft.Log{
		logEntry(2, 1, "two"),
		logEntry(3, 2, "three"),
	}); err != nil {
		t.Fatal(err)
	}
	var got raft.Log
	if err := store.GetLog(2, &got); err != nil {
		t.Fatal(err)
	}
	if got.Index != 2 || got.Term != 1 || string(got.Data) != "two" ||
		string(got.Extensions) != "x" {
		t.Fatalf("log round trip: %+v", got)
	}
	if first, _ := store.FirstIndex(); first != 1 {
		t.Fatalf("first=%d", first)
	}
	if last, _ := store.LastIndex(); last != 3 {
		t.Fatalf("last=%d", last)
	}
}

func TestStoreLogsIsAtomicOnInvalidEntry(t *testing.T) {
	store := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	if err := store.StoreLog(logEntry(1, 1, "one")); err != nil {
		t.Fatal(err)
	}
	err := store.StoreLogs([]*raft.Log{logEntry(2, 1, "two"), nil})
	if err == nil {
		t.Fatal("nil entry accepted")
	}
	if last, _ := store.LastIndex(); last != 1 {
		t.Fatalf("batch partially applied, last=%d", last)
	}
}

func TestDeleteRange(t *testing.T) {
	store := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	for index := uint64(1); index <= 6; index++ {
		if err := store.StoreLog(logEntry(index, 1, "x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.DeleteRange(2, 5); err != nil {
		t.Fatal(err)
	}
	for _, index := range []uint64{2, 3, 4, 5} {
		if err := store.GetLog(index, &raft.Log{}); !errors.Is(err, raft.ErrLogNotFound) {
			t.Fatalf("log %d still present: %v", index, err)
		}
	}
	for _, index := range []uint64{1, 6} {
		if err := store.GetLog(index, &raft.Log{}); err != nil {
			t.Fatalf("log %d missing: %v", index, err)
		}
	}
	if err := store.DeleteRange(6, 6); err != nil {
		t.Fatalf("single-entry range: %v", err)
	}
	if last, _ := store.LastIndex(); last != 1 {
		t.Fatalf("last=%d", last)
	}
	// Deleting the whole prefix keeps the tail intact, which is what Raft
	// relies on after a snapshot.
	for index := uint64(7); index <= 8; index++ {
		if err := store.StoreLog(logEntry(index, 1, "x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.DeleteRange(1, 7); err != nil {
		t.Fatal(err)
	}
	if first, _ := store.FirstIndex(); first != 8 {
		t.Fatalf("first after prefix delete=%d", first)
	}
}

func TestStableStoreAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	store := openTest(t, path)
	if err := store.Set([]byte("LastVoteCand"), []byte("meta-2")); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64([]byte("CurrentTerm"), 7); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64([]byte("LastVoteTerm"), 6); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreLog(logEntry(9, 7, "durable")); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Get([]byte("LastVoteCand")); err != nil ||
		!bytes.Equal(got, []byte("meta-2")) {
		t.Fatalf("Get=%q err=%v", got, err)
	}
	if got, err := store.GetUint64([]byte("CurrentTerm")); err != nil || got != 7 {
		t.Fatalf("GetUint64=%d err=%v", got, err)
	}
	if missing, err := store.Get([]byte("absent")); err != nil || missing != nil {
		t.Fatalf("missing Get=%q err=%v", missing, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetUint64([]byte("CurrentTerm")); !errors.Is(err, errClosed) {
		t.Fatalf("closed store err=%v", err)
	}

	reopened := openTest(t, path)
	if got, err := reopened.GetUint64([]byte("CurrentTerm")); err != nil || got != 7 {
		t.Fatalf("reopen term=%d err=%v", got, err)
	}
	var entry raft.Log
	if err := reopened.GetLog(9, &entry); err != nil || string(entry.Data) != "durable" {
		t.Fatalf("reopen log=%+v err=%v", entry, err)
	}
	if last, _ := reopened.LastIndex(); last != 9 {
		t.Fatalf("reopen last=%d", last)
	}
}

func TestOpenRequiresExistingDirectory(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "missing", "raft.db")); err == nil {
		t.Fatal("missing parent directory accepted")
	}
}

func TestOpenRejectsSymlinkPath(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.db")
	if err := os.WriteFile(target, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "raft.db")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(link); err == nil {
		t.Fatal("symlink database path accepted")
	}
}

func TestOpenReadOnlyDoesNotCreateOrMutate(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.db")
	if _, err := OpenReadOnly(missing); err == nil {
		t.Fatal("read-only open created a missing database")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing database stat err=%v", err)
	}

	path := filepath.Join(dir, "raft.db")
	store := openTest(t, path)
	if err := store.StoreLog(logEntry(1, 1, "before")); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	readOnly, err := OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readOnly.LastIndex(); err != nil || got != 1 {
		t.Fatalf("read-only last=%d err=%v", got, err)
	}
	if err := readOnly.StoreLog(logEntry(2, 1, "must-reject")); err == nil {
		t.Fatal("read-only store accepted a write")
	}
	if err := readOnly.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("read-only open or rejected write changed database bytes")
	}
}
