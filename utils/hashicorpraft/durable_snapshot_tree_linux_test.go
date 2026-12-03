//go:build linux

package hashicorpraft

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/utils/raftstore"
)

func snapshotTreeCloseAndRebind(t *testing.T, n *Node) {
	t.Helper()
	address := n.opts.Bind
	t.Cleanup(func() {
		if err := n.Close(); err != nil {
			t.Errorf("snapshot tree fixture close: %v", err)
			return
		}
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Errorf("snapshot tree fixture port rebind: %v", err)
			return
		}
		if err := listener.Close(); err != nil {
			t.Errorf("snapshot tree fixture rebound port close: %v", err)
		}
		t.Log("snapshot tree fixture joined and one owned TCP port rebound")
	})
}

func requireZeroDurableSnapshotTrees(t *testing.T, out DurableStateObservation, trees []DurableSnapshotTree, err, want error) {
	t.Helper()
	if err == nil || want != nil && !errors.Is(err, want) || !reflect.DeepEqual(out, DurableStateObservation{}) || trees != nil {
		t.Fatalf("snapshot trees failure did not return both zero results: err=%v want=%v zero_observation=%t nil_trees=%t", err, want, reflect.DeepEqual(out, DurableStateObservation{}), trees == nil)
	}
}

func TestObserveDurableSnapshotTreesRawInventoryAndLegacyCompatibility(t *testing.T) {
	n := durableObservationNode(t)
	snapshotTreeCloseAndRebind(t, n)
	if err := n.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Unpublished directories retain the original names-only observation and
	// must not acquire a tree record or make their files appear published.
	partial := filepath.Join(n.snapshotRoot.Name(), "tree-owned-unpublished.tmp")
	if err := os.Mkdir(partial, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(partial, "partial"), []byte("unpublished"), 0600); err != nil {
		t.Fatal(err)
	}
	legacy, err := n.ObserveDurableState(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	out, trees, err := n.ObserveDurableStateWithSnapshotTrees(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(out, legacy) || out.SHA256 != legacy.SHA256 || len(trees) != 2 || len(trees) != len(out.Snapshots) || !reflect.DeepEqual(out.Temporary, []string{"tree-owned-unpublished.tmp"}) {
		t.Fatal("richer observation changed the original complete v1 DTO or published inventory")
	}
	for i, tree := range trees {
		if tree.Version != 1 || tree.ID != out.Snapshots[i].ID || tree.Files != 2 || i > 0 && trees[i-1].ID >= tree.ID {
			t.Fatal("snapshot tree identity, files or order differs from the validated snapshots")
		}
		// This independent file read reproduces authority's hashSnapshotTree:
		// filepath.WalkDir lexical order, relative path + NUL, then raw bytes.
		// It deliberately does not use the returned per-file SHA values.
		digest := sha256.New()
		var rawBytes uint64
		err := filepath.WalkDir(filepath.Join(n.snapshotRoot.Name(), tree.ID), func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(filepath.Join(n.opts.Dir, snapshotsDirName), path)
			if err != nil {
				return err
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			_, _ = digest.Write([]byte(rel + "\x00"))
			_, _ = digest.Write(raw)
			rawBytes += uint64(len(raw))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if tree.Bytes != rawBytes || tree.SHA256 != hex.EncodeToString(digest.Sum(nil)) {
			t.Fatal("snapshot tree does not bind the independent raw-file inventory framing")
		}
		t.Logf("snapshot tree version=%d files=%d bytes=%d sha256=%s", tree.Version, tree.Files, tree.Bytes, tree.SHA256)
	}
	limits := raftstore.ObservationLimits{Records: legacy.Records, Bytes: legacy.Bytes}
	exact, ownedTrees, err := n.ObserveDurableStateWithSnapshotTrees(t.Context(), limits)
	if err != nil || !reflect.DeepEqual(exact, legacy) || !reflect.DeepEqual(ownedTrees, trees) {
		t.Fatalf("original exact shared limits changed: %v", err)
	}
	// Caller-owned output can be edited without changing the runtime or a
	// subsequent complete observation, including the new independent slice.
	trees[0] = DurableSnapshotTree{Version: 99, ID: "caller-only", SHA256: "caller-only"}
	again, againTrees, err := n.ObserveDurableStateWithSnapshotTrees(t.Context(), limits)
	if err != nil || !reflect.DeepEqual(again, legacy) || !reflect.DeepEqual(againTrees, ownedTrees) {
		t.Fatalf("caller tree mutation leaked into the owned observation: %v", err)
	}
	for _, limit := range []raftstore.ObservationLimits{
		{},
		{Records: limits.Records - 1, Bytes: limits.Bytes},
		{Records: limits.Records, Bytes: limits.Bytes - 1},
		{Records: raftstore.MaxObservationRecords + 1, Bytes: 1},
	} {
		legacyOut, legacyErr := n.ObserveDurableState(t.Context(), limit)
		requireZeroDurable(t, legacyOut, legacyErr, raftstore.ErrObservationLimit)
		out, trees, err := n.ObserveDurableStateWithSnapshotTrees(t.Context(), limit)
		requireZeroDurableSnapshotTrees(t, out, trees, err, raftstore.ErrObservationLimit)
	}
}

func TestObserveDurableSnapshotTreesErrorResultsAndLifecycle(t *testing.T) {
	n := durableObservationNode(t)
	snapshotTreeCloseAndRebind(t, n)
	if err := n.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	out, trees, err := n.ObserveDurableStateWithSnapshotTrees(nil, observeNodeLimits)
	requireZeroDurableSnapshotTrees(t, out, trees, err, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	out, trees, err = n.ObserveDurableStateWithSnapshotTrees(ctx, observeNodeLimits)
	requireZeroDurableSnapshotTrees(t, out, trees, err, context.Canceled)
	valid, trees, err := n.ObserveDurableStateWithSnapshotTrees(t.Context(), observeNodeLimits)
	if err != nil || len(trees) != 2 {
		t.Fatalf("real published tree fixtures missing: %v", err)
	}
	// Fail on the last snapshot only after a preceding tree was collected.
	// The public API must not leak that partial success slice on any error.
	statePath := filepath.Join(n.snapshotRoot.Name(), valid.Snapshots[len(valid.Snapshots)-1].ID, "state.bin")
	raw, err := os.ReadFile(statePath)
	if err != nil || len(raw) == 0 {
		t.Fatalf("read owned last state file: %v", err)
	}
	raw[0] ^= 1
	if err := os.WriteFile(statePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	out, trees, err = n.ObserveDurableStateWithSnapshotTrees(t.Context(), observeNodeLimits)
	requireZeroDurableSnapshotTrees(t, out, trees, err, ErrSnapshotIntegrity)
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	out, trees, err = n.ObserveDurableStateWithSnapshotTrees(t.Context(), observeNodeLimits)
	requireZeroDurableSnapshotTrees(t, out, trees, err, ErrClosed)
}
