package backend

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestArrayRaid0ImportFileAvoidsArraySpool(t *testing.T) {
	root := t.TempDir()
	memberRoots := []string{filepath.Join(root, "member-a"), filepath.Join(root, "member-b")}
	members := make([]ArrayMember, len(memberRoots))
	locals := make([]*Local, len(memberRoots))
	for i, memberRoot := range memberRoots {
		local, err := NewLocal(memberRoot)
		if err != nil {
			t.Fatal(err)
		}
		locals[i] = local
		members[i] = ArrayMember{ID: string(rune('a' + i)), Backend: local}
	}
	spool := filepath.Join(root, "spool")
	if err := os.MkdirAll(spool, 0o700); err != nil {
		t.Fatal(err)
	}
	a, err := NewArray(context.Background(), ArrayOptions{ID: "import-raid0", Level: "raid0", Members: members, TempDir: spool, Parallel: 1})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("raid0-import"), 1<<18)
	sourcePath := filepath.Join(root, "source")
	source, err := os.OpenFile(sourcePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := source.Sync(); err != nil {
		t.Fatal(err)
	}
	const key = "chunks/import-file"
	if err := a.ImportFile(context.Background(), key, source, int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(spool); err != nil || len(entries) != 0 {
		t.Fatalf("raid0 import left array spool files: %v %v", entries, err)
	}
	got := readArray(t, a, key)
	if !bytes.Equal(got, payload) {
		t.Fatal("imported payload mismatch")
	}
	index := a.members(key)[0]
	record, err := a.readRecord(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	partPath := filepath.Join(memberRoots[index], filepath.FromSlash(record.partKey(0)))
	sourceInfo, err := source.Stat()
	if err != nil {
		t.Fatal(err)
	}
	partInfo, err := os.Stat(partPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(sourceInfo, partInfo) {
		t.Fatal("local RAID0 importer did not preserve the source inode")
	}
}

func TestArrayRaid0ImportFileStreamsWhenMemberCannotImport(t *testing.T) {
	spool := t.TempDir()
	members := []ArrayMember{{ID: "a", Backend: NewMemory()}, {ID: "b", Backend: NewMemory()}}
	a, err := NewArray(context.Background(), ArrayOptions{ID: "import-memory", Level: "raid0", Members: members, TempDir: spool, Parallel: 1})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("memory-import"), 4096)
	source, err := os.CreateTemp(t.TempDir(), "source-")
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := a.ImportFile(context.Background(), "chunks/import-memory", source, int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if got := readArray(t, a, "chunks/import-memory"); !bytes.Equal(got, payload) {
		t.Fatal("memory import payload mismatch")
	}
}

func TestArrayRaid0ImportFileRejectsShortSourceWithoutPublishing(t *testing.T) {
	root := t.TempDir()
	members := make([]ArrayMember, 2)
	for i := range members {
		local, err := NewLocal(filepath.Join(root, "member-"+string(rune('a'+i))))
		if err != nil {
			t.Fatal(err)
		}
		members[i] = ArrayMember{ID: string(rune('a' + i)), Backend: local}
	}
	a, err := NewArray(context.Background(), ArrayOptions{ID: "import-short", Level: "raid0", Members: members, TempDir: filepath.Join(root, "spool"), Parallel: 1})
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.CreateTemp(root, "short-source-")
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.WriteString("short"); err != nil {
		t.Fatal(err)
	}
	const key = "chunks/import-short"
	if err := a.ImportFile(context.Background(), key, source, 6); err == nil {
		t.Fatal("short source unexpectedly imported")
	}
	if _, err := a.Stat(context.Background(), key); err == nil {
		t.Fatal("short source published an array record")
	}
}
