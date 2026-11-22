package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestArrayConfigHybridLocalS3(t *testing.T) {
	ctx := context.Background()
	server := newS3TestServer(t)
	local := filepath.Join(t.TempDir(), "local")
	config := ArrayConfig{ID: "hybrid", Level: "raid1", TempDir: t.TempDir(), Members: []MemberConfig{
		{ID: "nvme", Type: "local", Path: local},
		{ID: "cloud", Type: "s3", S3: S3Config{Bucket: "bucket", Prefix: "mirror", Endpoint: server.server.URL, Region: "us-east-1", UsePathStyle: true, AccessKeyID: "test-key", SecretAccessKey: "test-secret", SessionToken: "test-session"}},
	}}
	array, err := config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("mixed local and S3\n"), 10000)
	if err := array.PutImmutable(ctx, "chunks/test", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	// Lose the complete local namespace, including its superblock, then reopen.
	if err := os.RemoveAll(local); err != nil {
		t.Fatal(err)
	}
	array, err = config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := array.Get(ctx, "chunks/test")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	if closeErr := reader.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("degraded read: %v", err)
	}
	if err := array.Repair(ctx, "chunks/test"); err != nil {
		t.Fatal(err)
	}
	objects, err := array.List(ctx, "chunks/")
	if err != nil || len(objects) != 1 || objects[0].Size != int64(len(payload)) {
		t.Fatalf("inventory: %v %v", objects, err)
	}
	// Also recover without S3: the repaired local member has a full replica.
	server.server.Close()
	reader, err = array.Get(ctx, "chunks/test")
	if err != nil {
		t.Fatal(err)
	}
	got, err = io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("repaired local read: %v", err)
	}
}

func TestArrayConfigRejectsOverlappingNamespaces(t *testing.T) {
	root := t.TempDir()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(root, alias); err != nil {
		t.Fatal(err)
	}
	for _, members := range [][]MemberConfig{
		{{ID: "a", Type: "local", Path: root}, {ID: "b", Type: "local", Path: filepath.Join(root, "nested")}},
		{{ID: "a", Type: "local", Path: filepath.Join(root, "new")}, {ID: "b", Type: "local", Path: filepath.Join(alias, "new")}},
		{{ID: "a", Type: "s3", S3: S3Config{URL: "s3://bucket/root"}}, {ID: "b", Type: "s3", S3: S3Config{URL: "s3://bucket/root/child"}}},
		{{ID: "a", Type: "s3", S3: S3Config{URL: "s3://bucket"}}, {ID: "b", Type: "s3", S3: S3Config{URL: "s3://bucket/child"}}},
		{{ID: "a", Type: "s3", S3: S3Config{URL: "s3://bucket/root", Endpoint: "https://example.com/"}}, {ID: "b", Type: "s3", S3: S3Config{URL: "s3://bucket/root", Endpoint: "https://example.com"}}},
		{{ID: "a", Type: "local", Path: string(os.PathSeparator)}, {ID: "b", Type: "local", Path: root}},
	} {
		c := ArrayConfig{ID: "overlap", Level: "raid1", Members: members}
		if err := c.Validate(); err == nil {
			t.Fatalf("accepted overlapping members: %+v", members)
		}
	}
}

func TestArrayConfigOpensWithUnconstructableMember(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	config := ArrayConfig{ID: "failed-local-open", Level: "raid1", TempDir: root, Members: []MemberConfig{
		{ID: "a", Type: "local", Path: filepath.Join(root, "a")},
		{ID: "b", Type: "local", Path: filepath.Join(root, "b")},
	}}
	array, err := config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("survive a member whose constructor fails")
	if err := array.PutImmutable(ctx, "object", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	path := config.Members[0].Path
	if err := os.Rename(path, path+".failed"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	array, err = config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := readArray(t, array, "object"); !bytes.Equal(got, payload) {
		t.Fatal("degraded read after leaf open failure")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	array, err = config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := array.Repair(ctx, "object"); err != nil {
		t.Fatal(err)
	}
	if _, err := array.Stat(ctx, "object"); err != nil {
		t.Fatal(err)
	}
}

func TestArrayConfigOpenExistingNeverInitializesStorage(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	spool := filepath.Join(root, "spool")
	config := ArrayConfig{ID: "read-only-open", Level: "raid1", TempDir: spool, Members: []MemberConfig{
		{ID: "a", Type: "local", Path: filepath.Join(root, "a")},
		{ID: "b", Type: "local", Path: filepath.Join(root, "b")},
	}}
	if _, err := config.OpenExisting(ctx); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("empty existing open: %v", err)
	}
	for _, path := range []string{config.Members[0].Path, config.Members[1].Path, spool} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("read-only open created %s: %v", path, err)
		}
	}
	array, err := config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := array.PutImmutable(ctx, "object", bytes.NewReader([]byte("payload")), 7); err != nil {
		t.Fatal(err)
	}
	existing, err := config.OpenExisting(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := readArray(t, existing, "object"); string(got) != "payload" {
		t.Fatalf("existing array read: %q", got)
	}
	missing := config.Members[1].Path
	if err := os.Rename(missing, missing+".removed"); err != nil {
		t.Fatal(err)
	}
	degraded, err := config.OpenExisting(ctx)
	if err != nil {
		t.Fatalf("degraded existing open: %v", err)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("degraded existing open recreated missing member: %v", err)
	}
	if got := readArray(t, degraded, "object"); string(got) != "payload" {
		t.Fatalf("degraded existing read: %q", got)
	}
}
