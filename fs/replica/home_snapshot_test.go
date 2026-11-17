package replica

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestHomeEngineMutationSnapshotBootstrap(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			base, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "home"), Engine: kind})
			if err != nil {
				t.Fatal(err)
			}
			home, err := NewHomeEngine(ctx, base, homeEngineConfig())
			if err != nil {
				_ = base.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = home.Close() })
			ns, err := meta.OpenNamespace(ctx, home)
			if err != nil {
				t.Fatal(err)
			}
			format, err := fsformat.New(64 << 10)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := meta.EnsureFormat(ctx, home, format); err != nil {
				t.Fatal(err)
			}
			entry, err := ns.Create(ctx, 1, "retained", meta.KindFile, 0o640, 17, 23)
			if err != nil {
				t.Fatal(err)
			}
			if err := ns.SetXattr(ctx, entry.Inode, "user.binary", []byte{255, 0, 1}, 0); err != nil {
				t.Fatal(err)
			}
			failure := errors.New("snapshot destination failed")
			if _, err := home.CaptureMutationSnapshot(ctx, &homeAdapterErrorWriter{err: failure}, meta.MutationSnapshotLimits{}); !errors.Is(err, failure) {
				t.Fatalf("destination error lost: %v", err)
			}
			// A failed destination must not poison unrelated Home writes.
			if _, err := ns.Create(ctx, 1, "after-failed-capture", meta.KindFile, 0o600, 0, 0); err != nil {
				t.Fatal(err)
			}
			position, err := home.Position(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var stream bytes.Buffer
			info, err := home.CaptureMutationSnapshot(ctx, &stream, meta.MutationSnapshotLimits{})
			if err != nil {
				t.Fatal(err)
			}
			if info.Sequence != position.Sequence || info.HomeIncarnation != position.HomeIncarnation || info.HomeEpoch != position.HomeEpoch || info.XXH3 == "" {
				t.Fatalf("snapshot lost Home position: info=%+v position=%+v", info, position)
			}
			options := meta.Options{Path: filepath.Join(t.TempDir(), "replica"), Engine: kind}
			installed, err := meta.InstallMutationSnapshot(ctx, &stream, homeEngineConfig(), options, meta.MutationSnapshotLimits{})
			if err != nil || !installed.Published || !installed.Durable || installed.Info != info {
				t.Fatalf("snapshot install: %+v err=%v", installed, err)
			}
			replica, err := meta.Open(options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = replica.Close() })
			if err := meta.InitMutationReplica(ctx, replica, homeEngineConfig()); err != nil {
				t.Fatalf("snapshot cannot join pinned stream: %v", err)
			}
			receipt, found, err := meta.ReadMutationSnapshotReceipt(ctx, replica, info.Domain)
			if err != nil || !found || receipt != info {
				t.Fatalf("snapshot receipt: %+v found=%t err=%v", receipt, found, err)
			}
			if err := home.Update(ctx, func(tx meta.Tx) error {
				return tx.Put([]byte("extension"), []byte("continued"), []byte("S+1"))
			}); err != nil {
				t.Fatal(err)
			}
			outbox, err := meta.NewOutbox(home.Base(), info.Domain)
			if err != nil {
				t.Fatal(err)
			}
			events, err := outbox.Read(ctx, info.Sequence, 1)
			if err != nil || len(events) != 1 {
				t.Fatalf("read S+1: %v events=%d", err, len(events))
			}
			if err := meta.ApplyMutationEvent(ctx, replica, events[0]); err != nil {
				t.Fatalf("continue after snapshot: %v", err)
			}
			if err := replica.View(ctx, func(tx meta.ReadTx) error {
				value, err := tx.Get([]byte("extension"), []byte("continued"))
				if err == nil && string(value) != "S+1" {
					return errors.New("incorrect continued value")
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHomeEngineMutationSnapshotSourceSyncPoisons(t *testing.T) {
	ctx := context.Background()
	base := &homeAdapterTestEngine{MemoryEngine: meta.NewMemoryEngine()}
	home, err := NewHomeEngine(ctx, base, homeEngineConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	failure := errors.New("source snapshot Sync failed")
	base.setSync(func(context.Context) error { return failure })
	if _, err := home.CaptureMutationSnapshot(ctx, io.Discard, meta.MutationSnapshotLimits{}); !errors.Is(err, failure) || !errors.Is(err, meta.ErrHomeUnavailable) {
		t.Fatalf("source failure: %v", err)
	}
	assertHomePoison(t, home, failure)
}

func TestHomeEngineMutationSnapshotCloseWaitsForWriter(t *testing.T) {
	ctx := context.Background()
	base, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "home"), Engine: meta.EngineNative})
	if err != nil {
		t.Fatal(err)
	}
	home, err := NewHomeEngine(ctx, base, homeEngineConfig())
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	writer := &homeCaptureBlockedWriter{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(writer.release) })
	defer release()
	captured := make(chan error, 1)
	go func() {
		_, err := home.CaptureMutationSnapshot(ctx, writer, meta.MutationSnapshotLimits{})
		captured <- err
	}()
	awaitHomeSignal(t, writer.entered)
	closed := make(chan error, 1)
	go func() { closed <- home.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close passed an active capture: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	release()
	if err := <-captured; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if _, err := home.CaptureMutationSnapshot(ctx, io.Discard, meta.MutationSnapshotLimits{}); !errors.Is(err, meta.ErrHomeUnavailable) {
		t.Fatalf("capture after close: %v", err)
	}
}

type homeCaptureBlockedWriter struct {
	entered, release chan struct{}
	once             sync.Once
}

func (w *homeCaptureBlockedWriter) Write(value []byte) (int, error) {
	w.once.Do(func() { close(w.entered); <-w.release })
	return len(value), nil
}
