package clustermeta

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestExactFollowerCheckpointRetainsJournalAndNativeWatermarks(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cfg := Config{Directory: filepath.Join(root, "a"), ClusterID: "cluster", NodeID: "a", PeerNodeID: "b", Epoch: 1, Incarnation: "seed", Role: Leader}
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bCfg := cfg
	bCfg.Directory, bCfg.NodeID, bCfg.PeerNodeID, bCfg.Role = filepath.Join(root, "b"), "b", "a", Follower
	b, err := Open(bCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	na, nb := newRestoreNative(), newRestoreNative()
	na.register(t, a)
	nb.register(t, b)
	if err = a.SetPeer(restoreLocalPeer{b}); err != nil {
		t.Fatal(err)
	}
	if err = a.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = a.Activate(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []DomainMutation{{"namespace", []byte("restored=retired-seed")}, {"placement", []byte("object=latest")}} {
		if _, err = a.Commit(ctx, edit.Domain, edit.Payload); err != nil {
			t.Fatal(err)
		}
	}
	// The source is stopped before this trusted external fencer is invoked.
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	fence := filepath.Join(root, "fence")
	if err = os.WriteFile(fence, []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Promote(ctx, PromoteOptions{OldLeaderID: "a", NewPeerNodeID: "a", Epoch: 2, Incarnation: "promoted", FenceCommand: []string{fence}}); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err = b.Export(&image); err != nil {
		t.Fatal(err)
	}
	opts := RestoreOptions{NodeID: "a", PeerNodeID: "b", Epoch: 2, Incarnation: "promoted", Role: Follower}
	for _, invalid := range []RestoreOptions{
		{NodeID: "a", PeerNodeID: "b", Epoch: 3, Incarnation: "promoted", Role: Follower},
		{NodeID: "a", PeerNodeID: "b", Epoch: 2, Incarnation: "different", Role: Follower},
		{NodeID: "b", PeerNodeID: "a", Epoch: 2, Incarnation: "promoted", Role: Follower},
		{NodeID: "a", PeerNodeID: "b", Epoch: 2, Incarnation: "promoted", Role: Leader},
	} {
		if _, err = ReplicaRestoreExactGeneration(bytes.NewReader(image.Bytes()), filepath.Join(t.TempDir(), "rejected"), invalid); err == nil {
			t.Fatal("unsafe clone accepted", invalid)
		}
	}
	cloneDirectory := filepath.Join(root, "replacement-a")
	cloned, err := ReplicaRestoreExactGeneration(bytes.NewReader(image.Bytes()), cloneDirectory, opts)
	if err != nil {
		t.Fatal(err)
	}
	if cloned.Active || cloned.Ready || cloned.Role != Follower || cloned.HeadHash != b.Status().HeadHash || cloned.Applied != b.Status().Applied || cloned.DomainApplied["namespace"] != 1 || cloned.DomainApplied["placement"] != 2 {
		t.Fatal("clone lost checkpoint or acquired admission", cloned)
	}
	if _, err = ReplicaRestoreExactGeneration(bytes.NewReader(image.Bytes()), cloneDirectory, opts); !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing clone overwritten: %v", err)
	}
	cloneCfg := Config{Directory: cloneDirectory, ClusterID: "cluster", NodeID: "a", PeerNodeID: "b", Epoch: 2, Incarnation: "promoted", Role: Follower}
	follower, err := Open(cloneCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	native := nb.clone()
	native.register(t, follower)
	if err = follower.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = b.SetPeer(restoreLocalPeer{follower}); err != nil {
		t.Fatal(err)
	}
	if err = b.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = b.Activate(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Commit(ctx, "namespace", []byte("after=checkpoint")); err != nil {
		t.Fatal(err)
	}
	if native.values["namespace"]["restored"] != "retired-seed" || native.values["namespace"]["after"] != "checkpoint" || native.markers["namespace"] != 3 {
		t.Fatal("checkpoint replay lost native state", native)
	}
}
