package hashicorpraft

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
)

func TestSnapshotStorePublishesCapturedAndInstalledEnvelopes(t *testing.T) {
	logger := hclog.New(&hclog.LoggerOptions{Level: hclog.Error, Output: io.Discard})
	_, transport := raft.NewInmemTransport("local")
	defer func() { _ = transport.Close() }()
	identity := snapshotTestIdentity("node-1")
	configuration := raftConfiguration([]Member{{
		ID: "node-1", Address: "local",
	}})
	fsm := newCallbackFSM(identity, Hooks{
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
			gotMeta.NodeID != "node-1" || gotMeta.GroupID != identity.GroupID ||
			gotMeta.Generation != identity.Generation ||
			gotMeta.ConfigurationSHA256 != identity.ConfigurationSHA256 ||
			!bytes.Equal(gotPayload, payload) {
			t.Fatalf("envelope meta=%+v payload=%q", gotMeta, gotPayload)
		}
	})

	t.Run("installed", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		remote := snapshotMetaForIdentity(identity, "leader", 12, 4)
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

func TestSnapshotStoreAcceptsPlanWidenedConfiguration(t *testing.T) {
	logger := hclog.New(&hclog.LoggerOptions{Level: hclog.Error, Output: io.Discard})
	_, transport := raft.NewInmemTransport("local")
	defer func() { _ = transport.Close() }()
	identity := snapshotTestIdentity("node-1")
	bootstrap := []Member{{ID: "node-1", Address: "local"}}
	planned := []Member{{ID: "node-1", Address: "local"}, {ID: "node-2", Address: "127.0.0.1:54322"}}
	plan, err := BuildMembershipPlan(identity.ClusterID, identity.GroupID, 1, nil, bootstrap, planned, nil)
	if err != nil {
		t.Fatal(err)
	}
	fsm := newCallbackFSM(identity, Hooks{
		Apply: func(context.Context, *raft.Log) any { return nil }, Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}, context.Background(), 1024)
	fsm.setMembershipPlan(&plan)
	widened := raftConfiguration(planned)
	if digest, err := configurationDigest(widened); err != nil || digest == identity.ConfigurationSHA256 {
		t.Fatalf("fixture did not widen the static configuration: digest=%s err=%v", digest, err)
	}

	t.Run("create-and-open", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		sink, err := store.Create(1, 10, 3, widened, 2, transport)
		if err != nil {
			t.Fatalf("plan-widened snapshot create: %v", err)
		}
		payload := bytes.Repeat([]byte("widened"), 100)
		if _, err := sink.(interface{ writeCapturedPayload([]byte) (int, error) }).writeCapturedPayload(payload); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		meta, reader, err := store.Open(sink.ID())
		if err != nil {
			t.Fatalf("plan-widened snapshot open: %v", err)
		}
		defer func() { _ = reader.Close() }()
		if len(meta.Configuration.Servers) != 2 {
			t.Fatalf("durable snapshot configuration members=%d, want 2", len(meta.Configuration.Servers))
		}
	})

	t.Run("unknown-member-rejected", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		unknown := raftConfiguration([]Member{{ID: "node-1", Address: "local"}, {ID: "node-3", Address: "127.0.0.1:54323"}})
		if _, err := store.Create(1, 10, 3, unknown, 2, transport); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("unknown plan member err=%v", err)
		}
	})

	t.Run("without-plan-still-static", func(t *testing.T) {
		staticFSM := newCallbackFSM(identity, Hooks{
			Apply: func(context.Context, *raft.Log) any { return nil }, Capture: func(context.Context) ([]byte, error) { return nil, nil },
			Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
		}, context.Background(), 1024)
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, staticFSM)
		if _, err := store.Create(1, 10, 3, widened, 2, transport); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("widened configuration without a plan err=%v", err)
		}
	})
}

func TestSnapshotStoreRejectsWrongStaticConfigurationAndEnvelope(t *testing.T) {
	logger := hclog.New(&hclog.LoggerOptions{Level: hclog.Error, Output: io.Discard})
	_, transport := raft.NewInmemTransport("local")
	defer func() { _ = transport.Close() }()
	identity := snapshotTestIdentity("node-1")
	configuration := raftConfiguration([]Member{{
		ID: "node-1", Address: "local",
	}})
	wrongConfiguration := raftConfiguration([]Member{{
		ID: "node-1", Address: "127.0.0.1:54321",
	}})
	fsm := newCallbackFSM(identity, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}, context.Background(), 1024)

	t.Run("create-wrong-configuration", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		if _, err := store.Create(1, 10, 3, wrongConfiguration, 1, transport); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("wrong configuration err=%v", err)
		}
	})

	t.Run("create-zero-configuration-index", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		if _, err := store.Create(1, 10, 3, configuration, 0, transport); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("zero configuration index err=%v", err)
		}
	})

	t.Run("install-wrong-group-not-published", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		remote := snapshotMetaForIdentity(identity, "leader", 12, 4)
		remote.GroupID = "other-group"
		encoded, err := encodeSnapshot(remote, []byte("cross-group"))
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
		if err := sink.Close(); !errors.Is(err, ErrSnapshotIdentity) {
			t.Fatalf("wrong group close err=%v", err)
		}
		list, err := delegate.List()
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 0 {
			t.Fatalf("rejected install published snapshots: %+v", list)
		}
	})

	t.Run("open-durable-wrong-configuration", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := encodeSnapshot(snapshotMetaForIdentity(identity, "leader", 12, 4), []byte("state"))
		if err != nil {
			t.Fatal(err)
		}
		sink, err := delegate.Create(1, 12, 4, wrongConfiguration, 1, transport)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sink.Write(encoded); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		if _, _, err := store.Open(sink.ID()); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("durable wrong configuration err=%v", err)
		}
	})

	t.Run("open-durable-wrong-group", func(t *testing.T) {
		delegate, err := raft.NewFileSnapshotStoreWithLogger(t.TempDir(), 2, logger)
		if err != nil {
			t.Fatal(err)
		}
		remote := snapshotMetaForIdentity(identity, "leader", 12, 4)
		remote.GroupID = "other-group"
		encoded, err := encodeSnapshot(remote, []byte("state"))
		if err != nil {
			t.Fatal(err)
		}
		sink, err := delegate.Create(1, 12, 4, configuration, 1, transport)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sink.Write(encoded); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		store := newCallbackSnapshotStore(delegate, fsm)
		if _, _, err := store.Open(sink.ID()); !errors.Is(err, ErrSnapshotIdentity) {
			t.Fatalf("durable wrong group err=%v", err)
		}
	})
}
