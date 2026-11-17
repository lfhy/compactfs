//go:build linux

package replica

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestEventualSnapshotSpoolUnlinkFailureSealsNewUploads(t *testing.T) {
	for _, boundary := range []string{"commit", "replacement-begin"} {
		t.Run(boundary, func(t *testing.T) {
			ctx := context.Background()
			source := newReplicaStoreFixture(t)
			config := replicaStoreOptions(t, meta.EngineNative, source)
			store := openReplicaStoreTest(t, config)
			if result, err := store.Install(ctx, bytes.NewReader(source.wire), source.info); err != nil || !result.Ready {
				t.Fatalf("baseline install = %+v, %v", result, err)
			}
			receiver, err := NewEventualReceiver(ctx, EventualReceiverConfig{Engine: store, ReplicaID: "replica-b", Home: source.config, SourcePrincipal: "home-a", Snapshot: &EventualSnapshotReceiverConfig{Store: store, Directory: filepath.Dir(config.Options.Path)}})
			if err != nil {
				t.Fatal(err)
			}
			// This test expects receiver.Close's sticky cleanup error. Own its
			// teardown rather than borrowing a fixture that treats it as failure.
			t.Cleanup(func() {
				_ = receiver.Close()
				_ = os.RemoveAll(receiver.snapshotDirectory)
			})
			f := &eventualSnapshotRPCFixture{receiver: receiver, config: source.config}
			capture := func(value string) (meta.MutationSnapshotInfo, []byte) {
				t.Helper()
				if err := source.home.Update(ctx, func(tx meta.Tx) error {
					return tx.Put([]byte("spool-regression"), []byte("value"), []byte(value))
				}); err != nil {
					t.Fatal(err)
				}
				var wire bytes.Buffer
				info, err := source.home.CaptureMutationSnapshot(ctx, &wire, meta.MutationSnapshotLimits{})
				if err != nil {
					t.Fatal(err)
				}
				return info, wire.Bytes()
			}
			info, wire := capture("pending-upload")
			ready := eventualSnapshotBegin(t, f, info)
			eventualSnapshotUploadBytes(t, f, ready.Token, wire)
			next, _ := capture("next-upload")

			// Rename only the test-owned open file. Its descriptor still supplies
			// the complete stream, but a nonempty directory at its former Name
			// makes the real os.Remove fail with ENOTEMPTY on every uid.
			original := receiver.upload.file.Name()
			retained := filepath.Join(receiver.snapshotDirectory, "test-retained-upload")
			if err := os.Rename(original, retained); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(original, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(original, "marker"), []byte("owned unlink failure"), 0o600); err != nil {
				t.Fatal(err)
			}

			installed := source.info
			if boundary == "commit" {
				reply, err := eventualSnapshotDirect(t, f, "eventual.snapshot.commit", eventualSnapshotPart{EventualHome: eventualHome(source.config), Token: ready.Token, Offset: uint64(len(wire))})
				ack, ok := reply.(EventualSnapshotAck)
				if err != nil || !ok || ack.Info != info {
					t.Fatalf("durable commit before spool cleanup = %+v, %v", reply, err)
				}
				installed = info
			} else {
				_, err := eventualSnapshotDirect(t, f, "eventual.snapshot.begin", eventualSnapshotRequest{EventualHome: eventualHome(source.config), Info: next})
				eventualSnapshotRequireCode(t, err, string(cluster.CodeUnavailable))
			}
			failure := receiver.snapshotFailure
			if !errors.Is(failure, syscall.ENOTEMPTY) || receiver.upload != nil {
				t.Fatalf("real unlink failure was not retained: upload=%v, failure=%v", receiver.upload, failure)
			}
			before, err := os.ReadDir(receiver.snapshotDirectory)
			if err != nil || len(before) != 2 {
				t.Fatalf("unexpected owned spool artifacts: %v, %v", before, err)
			}
			for range 2 {
				_, err := eventualSnapshotDirect(t, f, "eventual.snapshot.begin", eventualSnapshotRequest{EventualHome: eventualHome(source.config), Info: next})
				eventualSnapshotRequireCode(t, err, string(cluster.CodeUnavailable))
			}
			after, err := os.ReadDir(receiver.snapshotDirectory)
			if err != nil || len(after) != len(before) {
				t.Fatalf("failed cleanup allocated another image: %v, %v", after, err)
			}
			for i := range before {
				if before[i].Name() != after[i].Name() || before[i].Type() != after[i].Type() {
					t.Fatal("spool artifacts changed after admission was sealed")
				}
			}
			contents, err := os.ReadFile(retained)
			if err != nil || !bytes.Equal(contents, wire) {
				t.Fatalf("retained owned stream changed: %v", err)
			}
			status, err := eventualSnapshotDirect(t, f, "eventual.status", eventualHome(source.config))
			if err != nil || !reflect.DeepEqual(status, receiver.status(installed.Sequence)) {
				t.Fatalf("spool failure blocked status: %+v, %v", status, err)
			}
			reply, err := eventualSnapshotDirect(t, f, "eventual.snapshot.receipt", eventualSnapshotRequest{EventualHome: eventualHome(source.config), Info: installed})
			ack, ok := reply.(EventualSnapshotAck)
			if err != nil || !ok || ack.Info != installed {
				t.Fatalf("spool failure blocked durable receipt: %+v, %v", reply, err)
			}

			if err := os.RemoveAll(original); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(retained); err != nil {
				t.Fatal(err)
			}
			_, err = eventualSnapshotDirect(t, f, "eventual.snapshot.begin", eventualSnapshotRequest{EventualHome: eventualHome(source.config), Info: next})
			eventualSnapshotRequireCode(t, err, string(cluster.CodeUnavailable))
			for range 2 {
				if err := receiver.Close(); !errors.Is(err, failure) {
					t.Fatalf("Close did not retain spool failure: %v", err)
				}
			}
			if _, err := os.Lstat(receiver.snapshotDirectory); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("empty owned spool directory was not removed: %v", err)
			}
		})
	}
}
