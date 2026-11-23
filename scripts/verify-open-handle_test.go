//go:build ignore

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWriteStatePublishesPrivateJSONAndRejectsReplacement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ready.json")
	value := stage{Name: "open", Inode: 7, Nlink: 1, Size: 3, ReadBytes: 3, Matches: true, SHA256: "00"}
	if err := writeState(path, value); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("state mode = %o, want 600", got)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got stage
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got != value {
		t.Fatalf("state = %#v, want %#v", got, value)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("temporary state remains: %v", err)
	}
	if err := writeState(path, value); err == nil {
		t.Fatal("replacing an existing state file succeeded")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(body) {
		t.Fatal("rejected replacement changed the published state")
	}
}

func TestWaitMarkerAcceptsOnlyRegularFiles(t *testing.T) {
	dir := t.TempDir()
	directory := filepath.Join(dir, "not-a-marker")
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := waitMarker(directory, 30*time.Millisecond); err == nil {
		t.Fatal("directory was accepted as a marker")
	}
	marker := filepath.Join(dir, "rename")
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := waitMarker(marker, time.Second); err != nil {
		t.Fatal(err)
	}
}
