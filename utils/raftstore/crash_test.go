package raftstore

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

const (
	sigkillHelperEnv   = "COMPACTFS_RAFTSTORE_SIGKILL_HELPER"
	sigkillDBEnv       = "COMPACTFS_RAFTSTORE_SIGKILL_DB"
	sigkillReadyEnv    = "COMPACTFS_RAFTSTORE_SIGKILL_READY"
	sigkillReadyMarker = "durable\n"
)

// TestStoreSurvivesSIGKILLAfterAcknowledgedWrites kills a separate test-binary
// process after StoreLogs, Set, and SetUint64 have returned. Reopening the same
// file checks the durability boundary without running test cleanup or a graceful
// store close in the writer.
func TestStoreSurvivesSIGKILLAfterAcknowledgedWrites(t *testing.T) {
	if path := os.Getenv(sigkillDBEnv); path != "" {
		runSIGKILLWriter(t, path, os.Getenv(sigkillReadyEnv))
		return
	}
	if runtime.GOOS == "windows" {
		t.Skip("SIGKILL process-loss test is Unix-specific")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "raft.db")
	ready := filepath.Join(dir, "ready")
	cmd := exec.Command(os.Args[0], "-test.run=^TestStoreSurvivesSIGKILLAfterAcknowledgedWrites$")
	cmd.Env = append(os.Environ(),
		sigkillHelperEnv+"=1",
		sigkillDBEnv+"="+path,
		sigkillReadyEnv+"="+ready,
	)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
wait:
	for {
		select {
		case err := <-exited:
			t.Fatalf("helper exited before acknowledgement: %v\n%s", err, output.String())
		case <-ticker.C:
			marker, err := os.ReadFile(ready)
			if err == nil && string(marker) == sigkillReadyMarker {
				break wait
			}
		case <-deadline.C:
			_ = cmd.Process.Kill()
			<-exited
			t.Fatalf("helper acknowledgement timeout\n%s", output.String())
		}
	}

	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill helper: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(10 * time.Second):
		t.Fatal("killed helper did not exit")
	}

	store, err := Open(path)
	if err != nil {
		t.Fatalf("reopen after SIGKILL: %v\n%s", err, output.String())
	}
	defer func() { _ = store.Close() }()

	if got, err := store.GetUint64([]byte("CurrentTerm")); err != nil || got != 17 {
		t.Fatalf("term=%d err=%v", got, err)
	}
	if got, err := store.Get([]byte("LastVoteCand")); err != nil || string(got) != "meta-3" {
		t.Fatalf("vote=%q err=%v", got, err)
	}
	for index := uint64(1); index <= 5; index++ {
		var entry raft.Log
		if err := store.GetLog(index, &entry); err != nil {
			t.Fatalf("get log %d: %v", index, err)
		}
		want := []byte{'v', byte('0' + index)}
		if entry.Index != index || entry.Term != 17 || !bytes.Equal(entry.Data, want) {
			t.Fatalf("log %d=%+v", index, entry)
		}
	}
	if last, err := store.LastIndex(); err != nil || last != 5 {
		t.Fatalf("last=%d err=%v", last, err)
	}
}

func runSIGKILLWriter(t *testing.T, path, ready string) {
	t.Helper()
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	logs := make([]*raft.Log, 0, 5)
	for index := uint64(1); index <= 5; index++ {
		logs = append(logs, &raft.Log{
			Index: index,
			Term:  17,
			Type:  raft.LogCommand,
			Data:  []byte{'v', byte('0' + index)},
		})
	}
	if err := store.StoreLogs(logs); err != nil {
		t.Fatal(err)
	}
	if err := store.Set([]byte("LastVoteCand"), []byte("meta-3")); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64([]byte("CurrentTerm"), 17); err != nil {
		t.Fatal(err)
	}

	marker, err := os.OpenFile(ready, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := marker.WriteString(sigkillReadyMarker); err != nil {
		_ = marker.Close()
		t.Fatal(err)
	}
	if err := marker.Sync(); err != nil {
		_ = marker.Close()
		t.Fatal(err)
	}
	if err := marker.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(24 * time.Hour)
}
