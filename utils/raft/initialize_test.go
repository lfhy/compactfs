package raft

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestInitializeCommandsOwnsBoundedStreamAndReplays(t *testing.T) {
	want := [][]byte{[]byte("first"), bytes.Repeat([]byte("L"), 24), []byte("last")}
	var previous []Entry
	for _, id := range []string{"a", "b"} {
		cfg := Config{Directory: t.TempDir(), ClusterID: "restored-group", NodeID: id, Members: []Member{{"a", 1, 100}, {"b", 1, 80}}, MaxEntryBytes: 32, MaxBatchEntries: 1, MaxBatchBytes: 8}
		cfg.Apply = func(context.Context, uint64, uint64, []byte) error {
			t.Fatal("offline initialization invoked Apply")
			return nil
		}
		cfg.Call = func(context.Context, string, Request) (Response, error) {
			t.Fatal("offline initialization invoked transport")
			return Response{}, nil
		}
		if err := InitializeFromCommands(context.Background(), cfg, func(yield func([]byte) error) error {
			for _, data := range want {
				borrowed := append([]byte(nil), data...)
				if err := yield(borrowed); err != nil {
					return err
				}
				clear(borrowed)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := InitializeFromCommands(context.Background(), cfg, func(yield func([]byte) error) error { return yield([]byte("replacement")) }); !errors.Is(err, os.ErrExist) {
			t.Fatal("existing initial identity was overwritten", err)
		}
		var replayed [][]byte
		cfg.Apply = func(_ context.Context, index, term uint64, data []byte) error {
			if term != 1 || index != uint64(len(replayed)+1) {
				return ErrSequence
			}
			replayed = append(replayed, append([]byte(nil), data...))
			return nil
		}
		cfg.Call = func(context.Context, string, Request) (Response, error) { return Response{}, ErrNotReady }
		node, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		state := node.Status()
		if state.Term != 1 || state.Commit != uint64(len(want)) || state.Last != state.Commit || state.Applied != 0 || state.Ready || !state.VotingReady {
			t.Fatal("offline initial state changed", state)
		}
		var entries []Entry
		for index, data := range want {
			entry, err := node.entryLocked(uint64(index + 1))
			if err != nil || entry.Kind != "command" || entry.Term != 1 || !bytes.Equal(entry.Data, data) {
				t.Fatal("offline command changed", entry, err)
			}
			entries = append(entries, entry)
		}
		if previous != nil && !reflect.DeepEqual(previous, entries) {
			t.Fatal("members provisioned different commands or checksums")
		}
		previous = entries
		if err = node.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(want, replayed) || node.Status().Applied != state.Commit {
			t.Fatal("committed initial prefix did not replay", replayed)
		}
		if err = node.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInitializeCommandsFailureNeverPublishesVoter(t *testing.T) {
	sourceErr := errors.New("source stream failed")
	for _, name := range []string{"source", "cancel", "oversized", "ignored-yield-error"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := Config{Directory: filepath.Join(t.TempDir(), "unpublished"), ClusterID: "new-group", NodeID: "a", MaxEntryBytes: 8, MaxBatchEntries: 1, MaxBatchBytes: 8}
			err := InitializeFromCommands(ctx, cfg, func(yield func([]byte) error) error {
				if err := yield([]byte("first")); err != nil {
					return err
				}
				switch name {
				case "source":
					if err := yield([]byte("second")); err != nil {
						return err
					}
					return sourceErr
				case "cancel":
					cancel()
					return yield([]byte("second"))
				case "oversized":
					return yield(make([]byte, 9))
				default:
					_ = yield(make([]byte, 9))
					return nil
				}
			})
			if err == nil || name == "source" && !errors.Is(err, sourceErr) || name == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal("stream failure lost", err)
			}
			if _, err := os.Stat(filepath.Join(cfg.Directory, "weighted-raft.db")); !os.IsNotExist(err) {
				t.Fatal("failed stream published voting identity", err)
			}
		})
	}
}
