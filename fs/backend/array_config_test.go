package backend

import (
	"bytes"
	"context"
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
	} {
		c := ArrayConfig{ID: "overlap", Level: "raid1", Members: members}
		if err := c.Validate(); err == nil {
			t.Fatalf("accepted overlapping members: %+v", members)
		}
	}
}
