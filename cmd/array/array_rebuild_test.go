package array

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	mountcli "github.com/lfhy/compactfs/cmd/mount"
	setupcli "github.com/lfhy/compactfs/cmd/setup"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
)

func TestArrayOnlineRebuildCLIDeclaredUnavailableMemberConverges(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "array.toml")
	setup := setupcli.New()
	if err := setup.Init("-c", file, "--yes", "--config-only", "--level", "raid5", "--codec", "none", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	serving, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	defer serving.Close()
	put := serving.Backend.(interface {
		PutImmutable(context.Context, string, io.Reader, int64) error
	})
	payloads := make(map[string][]byte)
	for i := 0; i < 8; i++ {
		key := "chunks/cli-tolerant-" + string(rune('a'+i))
		payload := bytes.Repeat([]byte("cli tolerant rebuild "+key), 600)
		if err := put.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		payloads[key] = payload
	}
	member := mount.Profile.Array.Members[0]
	if err := os.Rename(member.Path, member.Path+".failed"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(member.Path, 0o755); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(t.TempDir(), "rebuild-state")
	rebuild := &Command{}
	if err := rebuild.Init("rebuild", "-c", file, "--state-dir", stateDir, "--unavailable-member", member.ID); err != nil {
		t.Fatal(err)
	}
	if err := rebuild.Run(); err != nil {
		t.Fatalf("declared-unavailable rebuild: %v", err)
	}
	array, err := mount.Profile.Array.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	status, err := array.ReadRebuildStatus(backend.ArrayRebuildOptions{StateDirectory: stateDir})
	if err != nil {
		t.Fatal(err)
	}
	if status.State != "complete" || status.Processed != status.Total || status.Failed != 0 || len(status.PendingRepairs) == 0 {
		t.Fatalf("unexpected tolerant status: %+v", status)
	}
	if len(status.UnavailableMembers) != 1 || status.UnavailableMembers[0] != member.ID {
		t.Fatalf("unavailable members=%v want %s", status.UnavailableMembers, member.ID)
	}
	for key, payload := range payloads {
		reader, err := serving.Backend.Get(ctx, key)
		if err != nil {
			t.Fatalf("%s during tolerant rebuild: %v", key, err)
		}
		got, readErr := io.ReadAll(reader)
		closeErr := reader.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(got, payload) {
			t.Fatalf("%s readback during tolerant rebuild: %v %v equal=%t", key, readErr, closeErr, bytes.Equal(got, payload))
		}
	}
	converge := &Command{}
	if err := converge.Init("rebuild", "-c", file, "--state-dir", stateDir); err != nil {
		t.Fatal(err)
	}
	if err := converge.Run(); err != nil {
		t.Fatalf("converge pending repairs: %v", err)
	}
	status, err = array.ReadRebuildStatus(backend.ArrayRebuildOptions{StateDirectory: stateDir})
	if err != nil {
		t.Fatal(err)
	}
	if status.State != "complete" || len(status.PendingRepairs) != 0 || len(status.UnavailableMembers) != 0 {
		t.Fatalf("pending repairs did not converge: %+v", status)
	}
	for key, payload := range payloads {
		reader, err := serving.Backend.Get(ctx, key)
		if err != nil {
			t.Fatalf("%s after convergence: %v", key, err)
		}
		got, readErr := io.ReadAll(reader)
		closeErr := reader.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(got, payload) {
			t.Fatalf("%s readback after convergence: %v %v equal=%t", key, readErr, closeErr, bytes.Equal(got, payload))
		}
	}
}

func TestArrayOnlineRebuildCLI(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "array.toml")
	setup := setupcli.New()
	if err := setup.Init("-c", file, "--yes", "--config-only", "--level", "raid5", "--codec", "none", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	serving, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	defer serving.Close()
	payloads := make(map[string][]byte)
	for i := 0; i < 16; i++ {
		key := "chunks/online-rebuild-" + string(rune('a'+i))
		payload := bytes.Repeat([]byte("online rebuild "+key), 700)
		if err := serving.Backend.(interface {
			PutImmutable(context.Context, string, io.Reader, int64) error
		}).PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		payloads[key] = payload
	}
	member := mount.Profile.Array.Members[0].Path
	if err := os.Rename(member, member+".failed"); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(t.TempDir(), "rebuild-state")
	rebuild := &Command{}
	if err := rebuild.Init("rebuild", "-c", file, "--state-dir", stateDir, "--rebuild-workers", "4"); err != nil {
		t.Fatal(err)
	}
	if err := rebuild.Run(); err != nil {
		t.Fatalf("online rebuild: %v", err)
	}
	array, err := mount.Profile.Array.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	status, err := array.ReadRebuildStatus(backend.ArrayRebuildOptions{StateDirectory: stateDir})
	if err != nil {
		t.Fatal(err)
	}
	if status.State != "complete" || status.Processed != status.Total || status.Total < len(payloads) || status.Repaired == 0 || status.Failed != 0 {
		t.Fatalf("unexpected rebuild status: %+v", status)
	}
	statusCLI := &Command{}
	if err := statusCLI.Init("rebuild", "-c", file, "--state-dir", stateDir, "--status"); err != nil {
		t.Fatal(err)
	}
	if err := statusCLI.Run(); err != nil {
		t.Fatalf("rebuild status: %v", err)
	}
	for key, payload := range payloads {
		reader, err := serving.Backend.Get(ctx, key)
		if err != nil {
			t.Fatalf("%s after online rebuild: %v", key, err)
		}
		got, readErr := io.ReadAll(reader)
		closeErr := reader.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("%s read: %v %v", key, readErr, closeErr)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("%s differs after online rebuild", key)
		}
	}
	// The serving process remains open throughout; a fresh write after the
	// rebuild proves the replacement member is back in every selected group.
	next := bytes.Repeat([]byte("write after rebuild"), 500)
	if err := serving.Backend.(interface {
		PutImmutable(context.Context, string, io.Reader, int64) error
	}).PutImmutable(ctx, "chunks/after-online-rebuild", bytes.NewReader(next), int64(len(next))); err != nil {
		t.Fatalf("write after online rebuild: %v", err)
	}
	reader, err := serving.Backend.Get(ctx, "chunks/after-online-rebuild")
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(got, next) {
		t.Fatalf("post-rebuild readback: %v %v equal=%t", readErr, closeErr, bytes.Equal(got, next))
	}
	overlap := &Command{}
	if err := overlap.Init("rebuild", "-c", file, "--state-dir", member); err != nil {
		t.Fatal(err)
	}
	if err := overlap.Run(); err == nil {
		t.Fatal("rebuild accepted a state directory inside a member namespace")
	}
	badWorkers := &Command{}
	if err := badWorkers.Init("rebuild", "-c", file, "--state-dir", stateDir, "--rebuild-workers", "33"); err == nil {
		t.Fatal("rebuild accepted --rebuild-workers outside 1..32")
	}
}
