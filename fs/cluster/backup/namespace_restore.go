package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
)

type NamespaceRestoreOptions struct {
	// Current is an immutable checkpoint of the current cluster, not the old
	// backup being restored. The caller must stop all exports/Meta and hold the
	// source writer lock until this method returns.
	Current      Checkpoint
	Authority    clustermeta.RestoreOptions
	VerifyObject func(context.Context, ObjectRoot) error
	// MaxMutationBytes bounds the complete in-memory restore WAL batch.
	MaxMutationBytes int
}

// InspectCurrent validates offline current files without changing any source.
// Unlike a backup manifest it reflects every namespace at its current state.
func (s Store) InspectCurrent(ctx context.Context, namespace, placement, authority string) (Checkpoint, error) {
	s, err := s.normalized()
	if err != nil {
		return Checkpoint{}, err
	}
	file, err := os.Open(authority)
	if err != nil {
		return Checkpoint{}, err
	}
	status, err := clustermeta.InspectRecord(contextReader{ctx, file})
	err = errors.Join(err, file.Close())
	if err != nil {
		return Checkpoint{}, err
	}
	c := Checkpoint{NamespacePath: namespace, PlacementPath: placement, AuthorityPath: authority, Header: Header{ClusterID: status.ClusterID, Incarnation: status.Incarnation, Epoch: status.Epoch, Sequence: status.Applied, HeadHash: status.HeadHash, DomainApplied: status.DomainApplied}}
	catalog, err := readImageNamespaces(ctx, namespace)
	if err != nil {
		return Checkpoint{}, err
	}
	names := make([]string, 0, len(catalog))
	for name := range catalog {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		inspection, err := meta.InspectBoltNamespace(ctx, namespace, catalog[name])
		if err != nil {
			return Checkpoint{}, err
		}
		ns := Namespace{Name: name, ID: catalog[name], VolumeID: inspection.VolumeID, Format: inspection.Format}
		if name == "" {
			c.Header.VolumeID, c.Header.Format = ns.VolumeID, ns.Format
		}
		if len(names) > 1 {
			c.Header.Namespaces = append(c.Header.Namespaces, ns)
		}
	}
	if err = c.Header.Validate(); err != nil {
		return Checkpoint{}, err
	}
	if _, err = s.validateLocal(ctx, c); err != nil {
		return Checkpoint{}, err
	}
	return c, nil
}

// RestoreNamespace preserves all current scopes except the explicitly selected
// one. It publishes a new directory only after the merged DBs, all object roots
// and the appended restore WAL agree. Activation/fencing remains external.
func (s Store) RestoreNamespace(ctx context.Context, key, destination string, options NamespaceRestoreOptions) (Restored, error) {
	s, err := s.normalized()
	if err != nil {
		return Restored{}, err
	}
	if options.VerifyObject == nil || destination == "" || options.Current.Header.Scope != nil || options.Authority.Role != clustermeta.Leader {
		return Restored{}, errors.New("current full offline checkpoint, object verifier and new leader restore identity required")
	}
	if options.MaxMutationBytes == 0 {
		options.MaxMutationBytes = 64 << 20
	}
	if options.MaxMutationBytes < 1024 || options.MaxMutationBytes > 256<<20 {
		return Restored{}, errors.New("restore WAL batch limit must be 1KiB..256MiB")
	}
	current := options.Current
	if err = current.Header.Validate(); err != nil {
		return Restored{}, err
	}
	currentRoots, err := s.validateLocal(ctx, current)
	if err != nil {
		return Restored{}, err
	}
	info, err := s.Load(ctx, key)
	if err != nil {
		return Restored{}, err
	}
	scope := info.Manifest.Header.Scope
	if scope == nil || info.Manifest.Header.ClusterID != current.Header.ClusterID {
		return Restored{}, errors.New("single namespace backup of the current cluster required")
	}
	if info.Manifest.Header.Epoch > current.Header.Epoch {
		return Restored{}, errors.New("backup authority epoch is ahead of the supplied current cluster")
	}
	target, err := meta.InspectBoltNamespace(ctx, current.NamespacePath, scope.ID)
	if err != nil {
		return Restored{}, err
	}
	if target.VolumeID != scope.VolumeID || target.Format != scope.Format {
		return Restored{}, errors.New("namespace backup does not match the current stable volume identity")
	}
	destination, err = filepath.Abs(destination)
	if err != nil {
		return Restored{}, err
	}
	if _, err = os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return Restored{}, fmt.Errorf("restore refuses existing destination: %w", err)
	}
	if err = utils.MkdirAll(filepath.Dir(destination), 0700); err != nil {
		return Restored{}, err
	}
	temporary, err := os.MkdirTemp(filepath.Dir(destination), ".compactfs-namespace-restore-*")
	if err != nil {
		return Restored{}, err
	}
	defer os.RemoveAll(temporary)
	selected := Checkpoint{Header: info.Manifest.Header}
	for _, image := range info.Manifest.Images {
		filename := filepath.Join(temporary, "selected-"+image.Kind+".db")
		if err = s.download(ctx, image, filename); err != nil {
			return Restored{}, err
		}
		if image.Kind == "namespace" {
			selected.NamespacePath = filename
		} else {
			selected.PlacementPath = filename
		}
	}
	restoredRoots, err := s.validateNamespaceLocal(ctx, selected)
	if err != nil {
		return Restored{}, err
	}
	if err = s.validateObjectRoots(ctx, selected, restoredRoots, info.Manifest.Objects); err != nil {
		return Restored{}, err
	}
	// Legacy extra roots remain subject to full object validation, even though
	// they are not dependencies of the merged namespace.
	selectedRequired := make(map[string]bool, len(restoredRoots))
	for _, root := range restoredRoots {
		selectedRequired[root.Key] = true
	}
	for _, root := range info.Manifest.Objects {
		if selectedRequired[root.Key] {
			continue
		}
		if err = options.VerifyObject(ctx, root); err != nil {
			return Restored{}, fmt.Errorf("verify selected backup object %s: %w", root.Key, err)
		}
	}
	expected := make([]ObjectRoot, 0, len(currentRoots)+len(restoredRoots))
	for _, root := range currentRoots {
		if root.Record.Descriptor.NamespaceID != scope.ID {
			expected = append(expected, root)
		}
	}
	expected = append(expected, restoredRoots...)
	if len(expected) > s.MaxObjects {
		return Restored{}, errors.New("merged object roots exceed snapshot limit")
	}
	sort.Slice(expected, func(i, j int) bool { return expected[i].Key < expected[j].Key })
	for _, root := range expected {
		if err = ctx.Err(); err != nil {
			return Restored{}, err
		}
		if err = options.VerifyObject(ctx, root); err != nil {
			return Restored{}, fmt.Errorf("verify merged object %s: %w", root.Key, err)
		}
	}
	namespace := filepath.Join(temporary, "namespace.db")
	placement := filepath.Join(temporary, "placement.db")
	if err = copyNamespaceImage(ctx, current.NamespacePath, namespace, s.MaxImageBytes); err != nil {
		return Restored{}, err
	}
	if err = copyNamespaceImage(ctx, current.PlacementPath, placement, s.MaxImageBytes); err != nil {
		return Restored{}, err
	}
	namespacePayloads, err := meta.NamespaceReplacementMutations(ctx, namespace, selected.NamespacePath, scope.ID, options.MaxMutationBytes, 4<<20)
	if err != nil {
		return Restored{}, err
	}
	used := 0
	for _, payload := range namespacePayloads {
		used += len(payload)
	}
	if used >= options.MaxMutationBytes {
		return Restored{}, errors.New("namespace replacement exhausted the restore batch limit")
	}
	selectedKeys := make([]string, 0, len(restoredRoots))
	for _, root := range restoredRoots {
		selectedKeys = append(selectedKeys, root.Key)
	}
	placementPayloads, err := clusterstore.NamespaceReferencedReplacementMutations(ctx, placement, selected.PlacementPath, scope.ID, selectedKeys, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects}, options.MaxMutationBytes-used)
	if err != nil {
		return Restored{}, err
	}
	mutations := make([]clustermeta.DomainMutation, 0, len(namespacePayloads)+len(placementPayloads))
	for _, payload := range namespacePayloads {
		mutations = append(mutations, clustermeta.DomainMutation{Domain: "namespace", Payload: payload})
	}
	for _, payload := range placementPayloads {
		mutations = append(mutations, clustermeta.DomainMutation{Domain: "placement", Payload: payload})
	}
	if options.Authority.Epoch == 0 {
		if current.Header.Epoch == math.MaxUint64 {
			return Restored{}, errors.New("authority epoch exhausted")
		}
		options.Authority.Epoch = current.Header.Epoch + 1
	}
	if options.Authority.Incarnation == "" {
		var nonce [16]byte
		if _, err = rand.Read(nonce[:]); err != nil {
			return Restored{}, err
		}
		options.Authority.Incarnation = hex.EncodeToString(nonce[:])
	}
	if options.Authority.Epoch <= current.Header.Epoch || options.Authority.Incarnation == current.Header.Incarnation || options.Authority.Incarnation == info.Manifest.Header.Incarnation {
		return Restored{}, errors.New("namespace restore requires a new incarnation and greater current epoch")
	}
	options.Authority.AppendRecords = true
	source, err := os.Open(current.AuthorityPath)
	if err != nil {
		return Restored{}, err
	}
	restored, err := clustermeta.RestoreRecord(contextReader{ctx, source}, filepath.Join(temporary, "authority"), options.Authority)
	err = errors.Join(err, source.Close())
	if err != nil {
		return Restored{}, err
	}
	status, err := appendNamespaceRestore(ctx, temporary, namespace, placement, current.Header.ClusterID, options.Authority, restored.Consensus == "weighted-raft", mutations, s.MaxObjects)
	if err != nil {
		return Restored{}, err
	}
	header := current.Header
	header.Incarnation, header.Epoch, header.Sequence, header.HeadHash, header.DomainApplied = status.Incarnation, status.Epoch, status.Applied, status.HeadHash, status.DomainApplied
	merged := Checkpoint{Header: header, NamespacePath: namespace, PlacementPath: placement, AuthorityPath: filepath.Join(temporary, "authority-image.db")}
	roots, err := s.validateLocal(ctx, merged)
	if err != nil {
		return Restored{}, err
	}
	if !reflect.DeepEqual(roots, expected) {
		return Restored{}, errors.New("merged checkpoint differs from preserved and restored roots")
	}
	for _, path := range []string{selected.NamespacePath, selected.PlacementPath, merged.AuthorityPath} {
		if err = os.Remove(path); err != nil {
			return Restored{}, err
		}
	}
	result := Restored{Version: SingleNamespaceVersion, SourceKey: key, Source: info.Manifest.Header, Header: header, Authority: status, Created: time.Now().UTC(), ActivationNeeded: true}
	data, err := json.Marshal(result)
	if err != nil {
		return Restored{}, err
	}
	marker, err := os.OpenFile(filepath.Join(temporary, "restore.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return Restored{}, err
	}
	_, err = marker.Write(data)
	if err == nil {
		err = marker.Sync()
	}
	err = errors.Join(err, marker.Close())
	if err != nil {
		return Restored{}, err
	}
	if err = utils.SyncDir(temporary); err != nil {
		return Restored{}, err
	}
	if err = ctx.Err(); err != nil {
		return Restored{}, err
	}
	if err = publishDirectory(temporary, destination); err != nil {
		return Restored{}, err
	}
	return result, utils.SyncDir(filepath.Dir(destination))
}

func copyNamespaceImage(ctx context.Context, source, destination string, max int64) error {
	from, err := os.Open(source)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	n, err := io.Copy(to, io.LimitReader(contextReader{ctx, from}, max+1))
	if err == nil && (n == 0 || n > max) {
		err = errors.New("current checkpoint image exceeds limit")
	}
	if err == nil {
		err = to.Sync()
	}
	return errors.Join(err, to.Close())
}

func appendNamespaceRestore(ctx context.Context, directory, namespace, placement, clusterID string, options clustermeta.RestoreOptions, weighted bool, mutations []clustermeta.DomainMutation, maxObjects int) (clustermeta.Status, error) {
	engineID, engineVersion := clustermeta.EnginePairedAuthority, clustermeta.EngineVersionV1
	if weighted {
		engineID = clustermeta.EngineWeightedRaft
	}
	authority, err := clustermeta.Open(clustermeta.Config{Directory: filepath.Join(directory, "authority"), ClusterID: clusterID, NodeID: options.NodeID, PeerNodeID: options.PeerNodeID, Incarnation: options.Incarnation, Epoch: options.Epoch, Role: clustermeta.Leader, Engine: engineID, EngineVersion: engineVersion, MaxEntryBytes: 64 << 20, Weighted: weighted})
	if err != nil {
		return clustermeta.Status{}, err
	}
	defer authority.Close()
	base, err := meta.OpenBolt(namespace, meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		return clustermeta.Status{}, err
	}
	engine, err := replica.NewEngine(base, authority, "namespace")
	if err != nil {
		base.Close()
		return clustermeta.Status{}, err
	}
	defer engine.Close()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{MaxObjectBytes: 1 << 30, MaxConcurrent: 1})
	if err != nil {
		return clustermeta.Status{}, err
	}
	defer client.Close()
	index, err := clusterstore.Open(clusterstore.Config{Path: placement, Client: client, Nodes: func() []clusterstore.Member { return nil }, MaxObjectBytes: 1 << 30, MaxConcurrent: 1, MaxListEntries: maxObjects})
	if err != nil {
		return clustermeta.Status{}, err
	}
	defer index.Close()
	leases, err := writerlease.New(authority, writerlease.DefaultMax)
	if err != nil {
		return clustermeta.Status{}, err
	}
	if err = leases.Replay(ctx); err != nil {
		return clustermeta.Status{}, err
	}
	if err = authority.Register("placement", index.Apply); err != nil {
		return clustermeta.Status{}, err
	}
	if err = authority.RegisterWatermark("placement", index.AppliedSequence); err != nil {
		return clustermeta.Status{}, err
	}
	if err = authority.AppendRestoreRecords(ctx, mutations); err != nil {
		return clustermeta.Status{}, err
	}
	status := authority.Status()
	// No Raft engine is started in this unpublished restore directory. Report
	// its reserved offline identity, rather than a runtime election result.
	status.Role = options.Role
	if status.Ready || status.Active || status.Pending {
		return clustermeta.Status{}, errors.New("namespace restore authority unexpectedly active or unfinished")
	}
	file, err := os.OpenFile(filepath.Join(directory, "authority-image.db"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return clustermeta.Status{}, err
	}
	err = authority.Export(file)
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	return status, err
}
