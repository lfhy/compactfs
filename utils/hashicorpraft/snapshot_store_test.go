package hashicorpraft

import (
	"bytes"
	"context"
	"io"
	"testing"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
)

func TestSnapshotStorePublishesCapturedAndInstalledEnvelopes(t *testing.T) {
	logger := hclog.New(&hclog.LoggerOptions{Level: hclog.Error, Output: io.Discard})
	_, transport := raft.NewInmemTransport("local")
	defer func() { _ = transport.Close() }()
	configuration := raft.Configuration{Servers: []raft.Server{{
		Suffrage: raft.Voter, ID: "node-1", Address: "local",
	}}}
	fsm := newCallbackFSM(Identity{
		Engine: EngineName, FormatVersion: FormatVersion,
		ClusterID: "cluster", NodeID: "node-1",
	}, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}, context.Background(), 1024)

	t.Run("captured", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		sink, err := store.Create(1, 10, 3, configuration, 1, transport)
		if err != nil {
			t.Fatal(err)
		}
		captureSink := sink.(interface{ writeCapturedPayload([]byte) (int, error) })
		payload := bytes.Repeat([]byte("state"), 100)
		if _, err := captureSink.writeCapturedPayload(payload); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatalf("second close: %v", err)
		}
		meta, reader, err := store.Open(sink.ID())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reader.Close() }()
		if meta.Index != 10 || meta.Term != 3 {
			t.Fatalf("raft meta=%+v", meta)
		}
		gotMeta, gotPayload, err := decodeSnapshot(reader, 1024)
		if err != nil {
			t.Fatal(err)
		}
		if gotMeta.AppliedIndex != 10 || gotMeta.AppliedTerm != 3 ||
			gotMeta.NodeID != "node-1" || !bytes.Equal(gotPayload, payload) {
			t.Fatalf("envelope meta=%+v payload=%q", gotMeta, gotPayload)
		}
	})

	t.Run("installed", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		remote := SnapshotMeta{
			Engine: EngineName, FormatVersion: FormatVersion,
			ClusterID: "cluster", NodeID: "leader",
			AppliedIndex: 12, AppliedTerm: 4,
		}
		payload := bytes.Repeat([]byte("remote"), 100)
		encoded, err := encodeSnapshot(remote, payload)
		if err != nil {
			t.Fatal(err)
		}
		sink, err := store.Create(1, 12, 4, configuration, 1, transport)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sink.Write(encoded); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatalf("second close: %v", err)
		}
		_, reader, err := store.Open(sink.ID())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reader.Close() }()
		gotMeta, gotPayload, err := decodeSnapshot(reader, 1024)
		if err != nil {
			t.Fatal(err)
		}
		if gotMeta != remote || !bytes.Equal(gotPayload, payload) {
			t.Fatalf("meta=%+v payload=%q", gotMeta, gotPayload)
		}
	})
}
