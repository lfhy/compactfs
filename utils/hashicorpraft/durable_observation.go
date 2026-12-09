package hashicorpraft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// DurableSnapshotObservation owns one complete published snapshot. The digests
// bind exact metadata, adapter-envelope and payload bytes, not native semantic
// equality or producer signatures. Meta and Envelope must agree on index/term.
type DurableSnapshotObservation struct {
	ID             string
	Meta           raft.SnapshotMeta
	Envelope       SnapshotMeta
	Payload        []byte
	MetadataSHA256 string
	StateSHA256    string
	PayloadSHA256  string
}

// DurableStateObservation combines a transaction-consistent owned store image
// with a separately read, strictly validated snapshot inventory. This is not a
// cross-file/database atomic cut, commit/FSM proof, quorum or serving authority.
// Snapshots and Temporary are sorted by ID/name. Temporary directories are
// unpublished; only their names/types are observed, never their partial files.
// SHA256 covers every returned field except itself, including owned payloads.
type DurableStateObservation struct {
	Version  uint32
	Identity Identity
	Store    StoreObservation
	// Configuration is the observed engine's latest static voter set. The
	// upstream API does not prove its committed index; no such index is inferred.
	Configuration raft.Configuration
	Snapshots     []DurableSnapshotObservation
	Temporary     []string
	Records       uint64
	Bytes         uint64
	SHA256        string
}

// ObserveDurableState reads Node's actual owned store and snapshot directory.
// Every published directory must contain exactly two regular files; metadata,
// CRC, envelope, static configuration and bound producer are checked, without
// calling the upstream unbounded Open/List readers or creating another store.
// A caller must independently prove a complete snapshot/log recovery range and
// bind it to a real completed FSM/barrier/native cut. Future logs/snapshots are
// not classified as committed by this local observation.
//
// Mandatory shared limits charge raw store records and each directory name,
// metadata/state file before decoding/copying. Inventory names are charged for
// both the initial and final stability scans. A concurrent publication/reap,
// invalid file, cancellation or limit failure returns a wholly zero result.
// startMu retains local ownership only; it does not stop Raft writes/snapshots.
// Cancellation cannot interrupt mutex/bbolt acquisition or a blocked filesystem.
func (n *Node) ObserveDurableState(ctx context.Context, limits raftstore.ObservationLimits) (DurableStateObservation, error) {
	return n.observeDurableState(ctx, limits, nil)
}

// DurableSnapshotTree binds the exact published metadata/state file bytes for
// one observed snapshot to the snapshot inventory's relative-path framing.
// SHA256 covers filepath.Join("snapshots", ID, "meta.json") + NUL + raw metadata
// followed by filepath.Join("snapshots", ID, "state.bin") + NUL + raw state.
// The prefix is relative to the original inventory root Dir/snapshots; the
// upstream FileSnapshotStore places its owned files one level below that root.
// Files and Bytes count
// actual files and raw file bytes, excluding the relative-path framing.
// This is a local raw-byte observation, not a semantic or authenticated proof.
type DurableSnapshotTree struct {
	Version uint32 `json:"version"`
	ID      string `json:"id"`
	Files   uint64 `json:"files"`
	Bytes   uint64 `json:"bytes"`
	SHA256  string `json:"sha256"`
}

// ObserveDurableStateWithSnapshotTrees performs the original bounded owned
// observation and additionally hashes each published snapshot's exact raw
// files using the inventory framing described by DurableSnapshotTree. Trees
// are sorted by ID, exclude unpublished temporary directories, and reuse the
// same charged file reads and final stability checks. The v1 observation and
// its Records, Bytes and SHA256 remain unchanged. A later snapshot does not
// replace a missing original seed, and no initial inventory binding is inferred.
// Every error returns both a wholly zero observation and a nil tree slice.
func (n *Node) ObserveDurableStateWithSnapshotTrees(ctx context.Context, limits raftstore.ObservationLimits) (DurableStateObservation, []DurableSnapshotTree, error) {
	var trees []DurableSnapshotTree
	out, err := n.observeDurableState(ctx, limits, func(tree DurableSnapshotTree) {
		trees = append(trees, tree)
	})
	if err != nil {
		return DurableStateObservation{}, nil, err
	}
	return out, trees, nil
}

func (n *Node) observeDurableState(ctx context.Context, limits raftstore.ObservationLimits, collectTree func(DurableSnapshotTree)) (DurableStateObservation, error) {
	var zero DurableStateObservation
	if ctx == nil {
		return zero, errors.New("hashicorpraft: nil durable observation context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if limits.Records == 0 || limits.Records > raftstore.MaxObservationRecords || limits.Bytes == 0 || limits.Bytes > raftstore.MaxObservationBytes {
		return zero, raftstore.ErrObservationLimit
	}
	n.startMu.Lock()
	defer n.startMu.Unlock()
	engine, err := n.running()
	if err != nil {
		return zero, err
	}
	n.mu.Lock()
	store, snapshots, root, identity := n.store, n.snapshots, n.snapshotRoot, n.identity
	n.mu.Unlock()
	if store == nil || snapshots == nil || root == nil {
		return zero, ErrNotStarted
	}
	observed, err := store.Observe(ctx, limits)
	if err != nil {
		return zero, err
	}
	validator := newStaticConfigurationLogStore(store, identity, n.opts.Membership, n.opts.Members)
	for i := range observed.Logs {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if err := validator.validate(&observed.Logs[i]); err != nil {
			return zero, fmt.Errorf("observe durable configuration: %w", err)
		}
	}
	boundStore := StoreObservation{Version: 1, Identity: identity, Store: observed}
	storeCanonical, err := json.Marshal(struct {
		Version     uint32
		Identity    Identity
		StoreSHA256 string
	}{1, identity, observed.SHA256})
	if err != nil {
		return zero, err
	}
	boundStore.SHA256 = sha256Hex(append([]byte("compactfs-hashicorp-store-observation-v1\x00"), storeCanonical...))
	out := DurableStateObservation{Version: 1, Identity: identity, Store: boundStore, Records: observed.Records, Bytes: observed.Bytes}
	charge := func(key string, size int64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if size < 0 || out.Records == limits.Records || uint64(len(key)) > limits.Bytes-out.Bytes || uint64(size) > limits.Bytes-out.Bytes-uint64(len(key)) {
			return raftstore.ErrObservationLimit
		}
		out.Records++
		out.Bytes += uint64(len(key)) + uint64(size)
		return nil
	}
	configuration, err := durableCurrentConfiguration(engine, identity)
	if err != nil {
		return zero, err
	}
	configurationRaw := raft.EncodeConfiguration(configuration)
	if err := charge("current-configuration", int64(len(configurationRaw))); err != nil {
		return zero, err
	}
	out.Configuration = configuration.Clone()
	if err := validateDurableSnapshotRoot(root); err != nil {
		return zero, err
	}
	names, err := durableDirectoryNames(ctx, root, "", charge)
	if err != nil {
		return zero, err
	}
	directoryIdentities := make(map[string]os.FileInfo, len(names))
	fileIdentities := make(map[string]os.FileInfo, 2*len(names))
	for _, name := range names {
		info, err := root.Lstat(name)
		if err != nil {
			return zero, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return zero, fmt.Errorf("%w: snapshot entry %q is not a regular directory", ErrSnapshotIntegrity, name)
		}
		directoryIdentities[name] = info
		if strings.HasSuffix(name, ".tmp") {
			out.Temporary = append(out.Temporary, name)
			continue
		}
		directory, err := root.OpenRoot(name)
		if err != nil {
			return zero, err
		}
		var tree *DurableSnapshotTree
		if collectTree != nil {
			tree = &DurableSnapshotTree{}
		}
		image, readErr := observeDurableSnapshotWithTree(ctx, directory, name, info, snapshots.fsm, charge, fileIdentities, tree)
		closeErr := directory.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			return zero, err
		}
		for _, anchor := range []struct {
			index         uint64
			configuration bool
		}{{image.Meta.Index, false}, {image.Meta.ConfigurationIndex, true}} {
			i := sort.Search(len(observed.Logs), func(i int) bool { return observed.Logs[i].Index >= anchor.index })
			if i < len(observed.Logs) && observed.Logs[i].Index == anchor.index {
				log := observed.Logs[i]
				if anchor.configuration && log.Type != raft.LogConfiguration || !anchor.configuration && log.Term != image.Meta.Term {
					return zero, fmt.Errorf("%w: retained snapshot index/configuration anchor contradicts log %d", ErrSnapshotIntegrity, anchor.index)
				}
			}
		}
		out.Snapshots = append(out.Snapshots, image)
		if collectTree != nil {
			collectTree(*tree)
		}
	}
	after, err := durableDirectoryNames(ctx, root, "", charge)
	if err != nil {
		return zero, err
	}
	if !equalDurableNames(names, after) {
		return zero, fmt.Errorf("%w: snapshot inventory changed during observation", ErrSnapshotIntegrity)
	}
	for name, before := range directoryIdentities {
		after, err := root.Lstat(name)
		if err != nil {
			return zero, err
		}
		if !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(before, after) {
			return zero, fmt.Errorf("%w: snapshot directory %q changed during observation", ErrSnapshotIntegrity, name)
		}
	}
	for name, before := range fileIdentities {
		after, err := root.Lstat(name)
		if err != nil {
			return zero, err
		}
		if !sameDurableFile(before, after) {
			return zero, fmt.Errorf("%w: snapshot file %q changed during inventory", ErrSnapshotIntegrity, name)
		}
	}
	if err := validateDurableSnapshotRoot(root); err != nil {
		return zero, err
	}
	if _, err := n.running(); err != nil {
		return zero, err
	}
	if _, err := durableCurrentConfiguration(engine, identity); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	canonical, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	out.SHA256 = sha256Hex(append([]byte("compactfs-hashicorp-durable-observation-v1\x00"), canonical...))
	return out, nil
}

func durableCurrentConfiguration(engine *raft.Raft, identity Identity) (raft.Configuration, error) {
	future := engine.GetConfiguration()
	if err := future.Error(); err != nil {
		return raft.Configuration{}, err
	}
	configuration := future.Configuration()
	if err := validateConfigurationIdentity(configuration, identity); err != nil {
		return raft.Configuration{}, err
	}
	return configuration, nil
}

func openDurableSnapshotRoot(path string) (*os.Root, error) {
	if err := rejectHashiCorpPathSymlinks(path); err != nil {
		return nil, err
	}
	before, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !before.IsDir() {
		return nil, fmt.Errorf("%w: snapshot root is not a directory", ErrSnapshotIntegrity)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	after, err := root.Lstat(".")
	if err != nil || !os.SameFile(before, after) {
		_ = root.Close()
		return nil, fmt.Errorf("%w: snapshot root changed while opening: %v", ErrSnapshotIntegrity, err)
	}
	if err := validateDurableSnapshotRoot(root); err != nil {
		_ = root.Close()
		return nil, err
	}
	return root, nil
}

func validateDurableSnapshotRoot(root *os.Root) error {
	if err := rejectHashiCorpPathSymlinks(root.Name()); err != nil {
		return err
	}
	pathInfo, err := os.Lstat(root.Name())
	if err != nil {
		return err
	}
	ownedInfo, err := root.Lstat(".")
	if err != nil {
		return err
	}
	if !pathInfo.IsDir() || pathInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(pathInfo, ownedInfo) {
		return fmt.Errorf("%w: owned snapshot directory path drifted", ErrSnapshotIntegrity)
	}
	return nil
}

func durableDirectoryNames(ctx context.Context, root *os.Root, prefix string, charge func(string, int64) error) ([]string, error) {
	directory, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	var names []string
	for {
		if err := ctx.Err(); err != nil {
			_ = directory.Close()
			return nil, err
		}
		entries, err := directory.ReadDir(1)
		if len(entries) != 0 {
			name := entries[0].Name()
			if err := charge(prefix+name, 0); err != nil {
				_ = directory.Close()
				return nil, err
			}
			if !utf8.ValidString(name) {
				_ = directory.Close()
				return nil, fmt.Errorf("%w: snapshot directory entry is not UTF-8", ErrSnapshotIntegrity)
			}
			names = append(names, name)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = directory.Close()
			return nil, err
		}
	}
	if err := directory.Close(); err != nil {
		return nil, err
	}
	sort.Strings(names)
	return names, nil
}

func equalDurableNames(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func observeDurableSnapshot(ctx context.Context, root *os.Root, id string, before os.FileInfo, fsm *callbackFSM, charge func(string, int64) error, files map[string]os.FileInfo) (DurableSnapshotObservation, error) {
	return observeDurableSnapshotWithTree(ctx, root, id, before, fsm, charge, files, nil)
}

func observeDurableSnapshotWithTree(ctx context.Context, root *os.Root, id string, before os.FileInfo, fsm *callbackFSM, charge func(string, int64) error, files map[string]os.FileInfo, tree *DurableSnapshotTree) (DurableSnapshotObservation, error) {
	var zero DurableSnapshotObservation
	current, err := root.Lstat(".")
	if err != nil {
		return zero, err
	}
	if !os.SameFile(before, current) {
		return zero, fmt.Errorf("%w: snapshot directory changed", ErrSnapshotIntegrity)
	}
	names, err := durableDirectoryNames(ctx, root, id+"/", charge)
	if err != nil {
		return zero, err
	}
	if len(names) != 2 || names[0] != "meta.json" || names[1] != "state.bin" {
		return zero, fmt.Errorf("%w: snapshot %q must contain exactly meta.json and state.bin", ErrSnapshotIntegrity, id)
	}
	metaRaw, err := readDurableSnapshotFile(ctx, root, "meta.json", id+"/meta.json", maxSnapshotMetaBytes, charge, files)
	if err != nil {
		return zero, err
	}
	var persisted persistedFreshSnapshotMeta
	if err := decodeDurableJSON(metaRaw, &persisted, true); err != nil {
		return zero, fmt.Errorf("%w: snapshot %q metadata: %v", ErrSnapshotIntegrity, id, err)
	}
	if persisted.ID != id || persisted.Version != raft.SnapshotVersion(1) || persisted.Index == 0 || persisted.Term == 0 || persisted.ConfigurationIndex == 0 || persisted.ConfigurationIndex > persisted.Index || persisted.Size < 0 || len(persisted.CRC) != 8 {
		return zero, fmt.Errorf("%w: snapshot %q metadata identity/frontier", ErrSnapshotIntegrity, id)
	}
	if err := validateConfigurationIdentity(persisted.Configuration, fsm.identity); err != nil {
		return zero, err
	}
	stateRaw, err := readDurableSnapshotFile(ctx, root, "state.bin", id+"/state.bin", fsm.maxSnapshotBytes+int64(maxSnapshotHeaderBytes)+snapshotWriteSlack, charge, files)
	if err != nil {
		return zero, err
	}
	if persisted.Size != int64(len(stateRaw)) {
		return zero, fmt.Errorf("%w: snapshot %q size differs", ErrSnapshotIntegrity, id)
	}
	crc := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = crc.Write(stateRaw)
	if !bytes.Equal(persisted.CRC, crc.Sum(nil)) {
		return zero, fmt.Errorf("%w: snapshot %q CRC mismatch", ErrSnapshotIntegrity, id)
	}
	meta, payload, err := decodeSnapshot(bytes.NewReader(stateRaw), fsm.maxSnapshotBytes)
	if err != nil {
		return zero, err
	}
	if err := fsm.validateSnapshot(meta); err != nil {
		return zero, err
	}
	if meta.AppliedIndex != persisted.Index || meta.AppliedTerm != persisted.Term {
		return zero, fmt.Errorf("%w: snapshot metadata/envelope frontier differs", ErrSnapshotIntegrity)
	}
	headerSize := binary.BigEndian.Uint64(stateRaw[:8])
	var header snapshotEnvelope
	if err := decodeDurableJSON(stateRaw[8:8+headerSize], &header, false); err != nil {
		return zero, fmt.Errorf("%w: snapshot envelope: %v", ErrSnapshotIntegrity, err)
	}
	after, err := durableDirectoryNames(ctx, root, id+"/", charge)
	if err != nil {
		return zero, err
	}
	if !equalDurableNames(names, after) {
		return zero, fmt.Errorf("%w: snapshot files changed", ErrSnapshotIntegrity)
	}
	for _, name := range names {
		after, err := root.Lstat(name)
		if err != nil {
			return zero, err
		}
		if !sameDurableFile(files[id+"/"+name], after) {
			return zero, fmt.Errorf("%w: snapshot %q file changed while reading pair", ErrSnapshotIntegrity, id)
		}
	}
	if tree != nil {
		digest := sha256.New()
		_, _ = io.WriteString(digest, filepath.Join(snapshotsDirName, id, "meta.json")+"\x00")
		_, _ = digest.Write(metaRaw)
		_, _ = io.WriteString(digest, filepath.Join(snapshotsDirName, id, "state.bin")+"\x00")
		_, _ = digest.Write(stateRaw)
		*tree = DurableSnapshotTree{Version: 1, ID: id, Files: 2, Bytes: uint64(len(metaRaw)) + uint64(len(stateRaw)), SHA256: hex.EncodeToString(digest.Sum(nil))}
	}
	return DurableSnapshotObservation{ID: id, Meta: persisted.SnapshotMeta, Envelope: meta, Payload: payload, MetadataSHA256: sha256Hex(metaRaw), StateSHA256: sha256Hex(stateRaw), PayloadSHA256: sha256Hex(payload)}, nil
}

func readDurableSnapshotFile(ctx context.Context, root *os.Root, name, key string, max int64, charge func(string, int64) error, files map[string]os.FileInfo) ([]byte, error) {
	before, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: snapshot file %q is not regular", ErrSnapshotIntegrity, key)
	}
	if before.Size() < 0 || before.Size() > max {
		return nil, fmt.Errorf("%w: snapshot file %q size %d", ErrSnapshotTooLarge, key, before.Size())
	}
	if err := charge(key, before.Size()); err != nil {
		return nil, err
	}
	// Reuse the existing platform reader flags (Linux nofollow/nonblocking),
	// then bind its descriptor to the expected file in the owned Root before
	// reading any bytes. This retains non-Linux build compatibility.
	file, _, err := openHashiCorpRegularFile(filepath.Join(root.Name(), name), before.Size()+1)
	if err != nil {
		return nil, err
	}
	info, statErr := file.Stat()
	if statErr != nil || !info.Mode().IsRegular() || !os.SameFile(before, info) || info.Size() != before.Size() {
		_ = file.Close()
		return nil, fmt.Errorf("%w: snapshot file changed before reading: %v", ErrSnapshotIntegrity, statErr)
	}
	if err := ctx.Err(); err != nil {
		_ = file.Close()
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, before.Size()+1))
	after, afterErr := file.Stat()
	closeErr := file.Close()
	if err := errors.Join(readErr, afterErr, closeErr); err != nil {
		return nil, err
	}
	pathAfter, pathErr := root.Lstat(name)
	if pathErr != nil {
		return nil, pathErr
	}
	if len(raw) != int(before.Size()) || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) || !os.SameFile(before, pathAfter) || !pathAfter.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: snapshot file %q changed while reading", ErrSnapshotIntegrity, key)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	files[key] = before
	return raw, nil
}

func sameDurableFile(before, after os.FileInfo) bool {
	return before != nil && after != nil && after.Mode().IsRegular() && os.SameFile(before, after) && before.Size() == after.Size() && before.ModTime().Equal(after.ModTime())
}

func decodeDurableJSON(raw []byte, destination any, newline bool) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(destination); err != nil {
		return err
	}
	if err := d.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing JSON data")
	}
	canonical, err := json.Marshal(destination)
	if err != nil {
		return err
	}
	if newline {
		canonical = append(canonical, '\n')
	}
	if !bytes.Equal(raw, canonical) {
		return errors.New("noncanonical, duplicate or omitted JSON fields")
	}
	return nil
}
