//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

const startupCrashChildEnvironment = "COMPACTFS_STARTUP_REPLAY_CRASH_CHILD"

type startupCrashValue struct {
	Sequence uint64
	Value    string
}

// A real durable native domain for this narrow owner crash boundary. The
// separate replica integration covers all three actual Meta participants.
func openStartupCrashNode(t *testing.T, root, address string) (*Authority, *bolt.DB) {
	t.Helper()
	cfg := hashicorpMarkerConfig(t, filepath.Join(root, "authority"))
	cfg.Role = Leader
	cfg.ReplicationTimeout = 5 * time.Second
	cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
	cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(root, "native.db"), 0600, nil)
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
		if err := db.Close(); err != nil && !errors.Is(err, bolt.ErrDatabaseNotOpen) {
			t.Error(err)
		}
	})
	if err := db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists([]byte("native")); return err }); err != nil {
		t.Fatal(err)
	}
	read := func(ctx context.Context) (startupCrashValue, error) {
		var value startupCrashValue
		err := db.View(func(tx *bolt.Tx) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			b := tx.Bucket([]byte("native"))
			raw := b.Get([]byte("sequence"))
			if len(raw) != 0 && len(raw) != 8 {
				return ErrSequence
			}
			if len(raw) == 8 {
				value.Sequence = binary.BigEndian.Uint64(raw)
			}
			value.Value = string(b.Get([]byte("value")))
			return nil
		})
		return value, err
	}
	if err := a.Register("native", func(_ context.Context, sequence uint64, payload []byte) error {
		err := db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("native"))
			raw := b.Get([]byte("sequence"))
			if len(raw) == 8 && binary.BigEndian.Uint64(raw) >= sequence {
				return nil
			}
			var seq [8]byte
			binary.BigEndian.PutUint64(seq[:], sequence)
			if err := b.Put([]byte("sequence"), seq[:]); err != nil {
				return err
			}
			return b.Put([]byte("value"), payload)
		})
		if err != nil {
			return err
		}
		return db.Sync()
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("native", func(ctx context.Context) (uint64, error) { value, err := read(ctx); return value.Sequence, err }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("native", SnapshotParticipant{
		Capture: func(ctx context.Context, cut SnapshotDomain) ([]byte, error) {
			value, err := read(ctx)
			if err != nil {
				return nil, err
			}
			if value.Sequence != cut.Applied {
				return nil, ErrSequence
			}
			return json.Marshal(value)
		},
		Restore: func(ctx context.Context, image SnapshotDomain) error {
			var expected startupCrashValue
			if err := json.Unmarshal(image.Payload, &expected); err != nil {
				return err
			}
			if expected.Sequence != image.Applied {
				return ErrSequence
			}
			proof, present, err := SnapshotStartupReplay(ctx, image)
			if err != nil {
				return err
			}
			if !present {
				return errors.New("crash fixture requires startup proof")
			}
			for _, entry := range proof.Entries {
				expected = startupCrashValue{Sequence: entry.Sequence, Value: string(entry.Payload)}
			}
			actual, err := read(ctx)
			if err != nil {
				return err
			}
			if actual != expected || actual.Sequence != proof.Applied {
				return errors.New("complete crash-domain content differs")
			}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	return a, db
}

func waitStartupCrashActive(t *testing.T, ctx context.Context, a *Authority) {
	t.Helper()
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatalf("startup crash activation: %+v %v", a.Status(), ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestHashiCorpSnapshotStartupReplaySIGKILLBeforeRetainedTail(t *testing.T) {
	if encoded := os.Getenv(startupCrashChildEnvironment); encoded != "" {
		var spec struct{ Root, Address string }
		if err := json.Unmarshal([]byte(encoded), &spec); err != nil {
			t.Fatal(err)
		}
		a, _ := openStartupCrashNode(t, spec.Root, spec.Address)
		a.snapshotStartupRetainedHook = func() {
			// This point follows all native verification and the production
			// retention decision, before NewRaft returns or any old tail Apply.
			if err := os.WriteFile(filepath.Join(spec.Root, "retained-cut-ready"), []byte("ready\n"), 0600); err != nil {
				panic(err)
			}
			select {}
		}
		if err := a.StartHashiCorpRaft(t.Context(), func(context.Context, Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
		t.Fatal("child passed the retained-cut crash boundary")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	root := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	first, firstDB := openStartupCrashNode(t, root, address)
	if err := first.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitStartupCrashActive(t, ctx, first)
	for _, value := range []string{"snapshot", "durable-native-tail"} {
		if _, err := first.Transact(ctx, "native", func(context.Context, uint64) ([]byte, error) { return []byte(value), nil }); err != nil {
			t.Fatal(err)
		}
		if value == "snapshot" {
			if err := first.CreateHashiCorpSnapshot(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	want := first.journalStatus()
	wantWM, err := first.readRaftWatermark()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := firstDB.Close(); err != nil {
		t.Fatal(err)
	}
	spec, _ := json.Marshal(struct{ Root, Address string }{root, address})
	command := exec.Command(os.Args[0], "-test.run=^TestHashiCorpSnapshotStartupReplaySIGKILLBeforeRetainedTail$", "-test.v", "-test.timeout=25s")
	command.Env = append(os.Environ(), startupCrashChildEnvironment+"="+string(spec))
	var stderr bytes.Buffer
	command.Stdout = &stderr
	command.Stderr = &stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	joined := false
	t.Cleanup(func() {
		if !joined {
			_ = command.Process.Kill()
			<-done
		}
		if bytes.Contains(stderr.Bytes(), []byte("WARNING: DATA RACE")) {
			t.Errorf("owned child race: %s", stderr.String())
		}
	})
	ready := filepath.Join(root, "retained-cut-ready")
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			joined = true
			t.Fatalf("child exited before retained-cut boundary: %v\n%s", err, stderr.String())
		case <-ctx.Done():
			t.Fatalf("retained-cut boundary: %v", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	waitErr := <-done
	joined = true
	var exit *exec.ExitError
	if !errors.As(waitErr, &exit) {
		t.Fatalf("child kill exit=%v\n%s", waitErr, stderr.String())
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || status.Signal() != syscall.SIGKILL {
		t.Fatalf("child exit was not expected SIGKILL: %v\n%s", waitErr, stderr.String())
	}
	if bytes.Contains(stderr.Bytes(), []byte("WARNING: DATA RACE")) {
		t.Fatalf("owned child race before kill: %s", stderr.String())
	}
	reopened, _ := openStartupCrashNode(t, root, address)
	// Inspect durable history before Start can reconcile or write anything.
	if got := reopened.journalStatus(); !equalHashiCorpApplicationCuts(hashicorpApplicationCut(want), hashicorpApplicationCut(got)) {
		t.Fatalf("SIGKILL after startup native verification lost the durable tail: want=%+v got=%+v", want, got)
	}
	if got, err := reopened.readRaftWatermark(); err != nil || got != wantWM {
		t.Fatalf("SIGKILL changed durable FSM: %+v %v", got, err)
	}
	if err := reopened.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatalf("cold replay after retained-cut SIGKILL: %v", err)
	}
	waitStartupCrashActive(t, ctx, reopened)
	if result, err := reopened.Transact(ctx, "native", func(context.Context, uint64) ([]byte, error) { return []byte("after-sigkill"), nil }); err != nil || result.Sequence != want.Last+1 {
		t.Fatalf("post-SIGKILL commit=%+v %v", result, err)
	}
	t.Log(fmt.Sprintf("actual owned SIGKILL after native verification, before Raft tail: durable sequence %d, FSM %d/%d retained and cold-open extended", want.Last, wantWM.Index, wantWM.Term))
}
