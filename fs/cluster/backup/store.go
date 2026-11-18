package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/zeebo/xxh3"
)

// Store owns no live metadata. Backend must be independent of the placement
// index being backed up, for example a separate Local directory or S3 prefix.
type Store struct {
	Backend          backend.Backend
	Prefix           string
	ClusterID        string
	VolumeID         string
	Retention        int
	TempDir          string
	MaxImageBytes    int64
	MaxManifestBytes int64
	MaxObjects       int
	MaxBackups       int
	Hooks            *Hooks
}

// Hooks borrows the caller's metadata protection lifecycle. BeforePublish must
// durably bind Info to its protection before the manifest can become visible.
// AfterPrune runs only after exact manifest absence and image deletion are
// confirmed. Finish ends process-local upload activity; published is true only
// if the manifest upload returned success, independently of retention errors.
// A failed/unknown upload must never cause Finish to discard its object roots.
type Hooks struct {
	BeforePublish func(context.Context, Info) error
	AfterPrune    func(context.Context, Info) error
	Finish        func(context.Context, string, bool) error
}

func (s Store) normalized() (Store, error) {
	if s.Backend == nil {
		return s, errors.New("independent backup backend required")
	}
	if s.Prefix == "" {
		s.Prefix = DefaultPrefix
	}
	if !cleanRelative(s.Prefix) || s.ClusterID != "" && !component(s.ClusterID) || s.VolumeID != "" && chunk.ValidateHash(s.VolumeID) != nil {
		return s, errors.New("invalid cluster backup prefix or identity")
	}
	if s.MaxImageBytes == 0 {
		s.MaxImageBytes = 1 << 30
	}
	if s.MaxManifestBytes == 0 {
		s.MaxManifestBytes = 64 << 20
	}
	if s.MaxObjects == 0 {
		s.MaxObjects = 100000
	}
	if s.MaxBackups == 0 {
		s.MaxBackups = 10000
	}
	if s.Retention == 0 {
		s.Retention = 7
	}
	if s.MaxImageBytes < 1 || s.MaxManifestBytes < 1 || s.MaxManifestBytes > 256<<20 || s.MaxObjects < 1 || s.MaxBackups < 1 || s.Retention < 1 {
		return s, errors.New("invalid cluster backup bounds or retention")
	}
	return s, nil
}

func (s Store) prefix() string {
	p := s.Prefix + "/"
	if s.ClusterID != "" {
		p += s.ClusterID + "/"
		if s.VolumeID != "" {
			p += s.VolumeID + "/"
		}
	}
	return p
}

func hashFile(ctx context.Context, filename string) (size int64, sum string, err error) {
	f, err := os.Open(filename)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := xxh3.New128()
	size, err = io.Copy(h, contextReader{ctx, f})
	return size, hex.EncodeToString(h.Sum(nil)), err
}

func (s Store) put(ctx context.Context, key string, r io.Reader, size int64) error {
	if immutable, ok := s.Backend.(backend.ImmutablePutter); ok {
		err := immutable.PutImmutable(ctx, key, r, size)
		if !errors.Is(err, backend.ErrNotSupported) {
			return err
		}
	}
	return s.Backend.Put(ctx, key, r, size)
}

func imagePaths(c Checkpoint) []struct{ kind, filename string } {
	if c.Header.Scope != nil {
		return []struct{ kind, filename string }{{"namespace", c.NamespacePath}, {"placement", c.PlacementPath}}
	}
	return []struct{ kind, filename string }{{"namespace", c.NamespacePath}, {"placement", c.PlacementPath}, {"authority", c.AuthorityPath}}
}

func (s Store) Create(ctx context.Context, source Source) (created Info, result error) {
	s, err := s.normalized()
	if err != nil || source == nil {
		if err == nil {
			err = errors.New("checkpoint source required")
		}
		return Info{}, err
	}
	dir, err := os.MkdirTemp(s.TempDir, ".compactfs-cluster-checkpoint-")
	if err != nil {
		return Info{}, err
	}
	defer os.RemoveAll(dir)
	c, err := source.Capture(ctx, dir)
	if s.Hooks != nil && s.Hooks.Finish != nil && c.Header.ProtectionID != "" {
		published := false
		// Cleanup must still be able to record completion after caller timeout.
		defer func() {
			finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			result = errors.Join(result, s.Hooks.Finish(finish, c.Header.ProtectionID, published))
		}()
		// Preserve this flag's address through the manifest publication below.
		return s.createCaptured(ctx, dir, c, err, &published)
	}
	return s.createCaptured(ctx, dir, c, err, nil)
}

func (s Store) createCaptured(ctx context.Context, dir string, c Checkpoint, captureErr error, published *bool) (Info, error) {
	err := captureErr
	if err != nil {
		return Info{}, err
	}
	if err := c.Header.Validate(); err != nil {
		return Info{}, err
	}
	if s.ClusterID != "" && s.ClusterID != c.Header.ClusterID || s.VolumeID != "" && s.VolumeID != c.Header.VolumeID {
		return Info{}, errors.New("checkpoint identity differs from backup selection")
	}
	for _, item := range imagePaths(c) {
		rel, e := filepath.Rel(dir, item.filename)
		stat, statErr := os.Lstat(item.filename)
		if e != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || statErr != nil || !stat.Mode().IsRegular() || stat.Size() < 1 || stat.Size() > s.MaxImageBytes {
			return Info{}, fmt.Errorf("invalid or oversized %s checkpoint image", item.kind)
		}
	}
	roots, err := s.validateLocal(ctx, c)
	if err != nil {
		return Info{}, err
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return Info{}, err
	}
	now := time.Now().UTC()
	id := now.Format("20060102T150405.000000000Z") + "-" + hex.EncodeToString(nonce[:])
	base := path.Join(s.Prefix, c.Header.ClusterID, c.Header.VolumeID, id)
	m := Manifest{Version: manifestVersion(c.Header), ID: id, Created: now, Header: c.Header, Objects: roots}
	for _, item := range imagePaths(c) {
		size, digest, err := hashFile(ctx, item.filename)
		if err != nil {
			return Info{}, err
		}
		key := base + "/" + item.kind + "-" + digest + ".db"
		f, err := os.Open(item.filename)
		if err != nil {
			return Info{}, err
		}
		err = s.put(ctx, key, f, size)
		err = errors.Join(err, f.Close())
		if err != nil {
			return Info{}, fmt.Errorf("upload %s image: %w", item.kind, err)
		}
		m.Images = append(m.Images, Image{Kind: item.kind, Key: key, Size: size, XXH3: digest})
	}
	data, err := json.Marshal(m)
	if err != nil || int64(len(data)) > s.MaxManifestBytes {
		return Info{}, errors.New("cluster backup manifest exceeds limit")
	}
	digest := chunk.Hash(data)
	key := base + "/manifest-" + digest + ".json"
	info := Info{Key: key, XXH3: digest, Manifest: m}
	if s.Hooks != nil && s.Hooks.BeforePublish != nil {
		if err := s.Hooks.BeforePublish(ctx, info); err != nil {
			return Info{}, fmt.Errorf("protect checkpoint manifest: %w", err)
		}
	}
	if err := s.put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		return Info{}, fmt.Errorf("publish checkpoint manifest: %w", err)
	}
	if published != nil {
		*published = true
	}
	s.ClusterID, s.VolumeID = c.Header.ClusterID, c.Header.VolumeID
	return info, s.Prune(ctx)
}

func (s Store) validateLocal(ctx context.Context, c Checkpoint) ([]ObjectRoot, error) {
	if c.Header.Scope != nil {
		return s.validateNamespaceLocal(ctx, c)
	}
	namespaces := c.Header.Namespaces
	if len(namespaces) == 0 {
		namespaces = []Namespace{{VolumeID: c.Header.VolumeID, Format: c.Header.Format}}
	}
	catalog, err := readImageNamespaces(ctx, c.NamespacePath)
	if err != nil || len(catalog) != len(namespaces) {
		return nil, errors.New("checkpoint namespace catalog differs from header")
	}
	inspections := make(map[string]meta.BoltInspection, len(namespaces))
	for _, ns := range namespaces {
		if id, ok := catalog[ns.Name]; !ok || id != ns.ID {
			return nil, errors.New("checkpoint namespace omitted or has a different catalog identity")
		}
		inspection, err := meta.InspectBoltNamespace(ctx, c.NamespacePath, ns.ID)
		if err != nil {
			return nil, fmt.Errorf("namespace %q image: %w", ns.Name, err)
		}
		if inspection.VolumeID != ns.VolumeID || inspection.Format != ns.Format || inspection.StagedChunks != 0 {
			return nil, errors.New("checkpoint depends on local raw cache or has a different namespace volume/format; drain backend before capture")
		}
		inspections[ns.ID] = inspection
	}
	if err := checkNamespaceSequence(ctx, c.NamespacePath, c.Header.DomainApplied["namespace"]); err != nil {
		return nil, err
	}
	if err := checkAuthority(ctx, c.AuthorityPath, c.Header); err != nil {
		return nil, err
	}
	var roots []ObjectRoot
	keys := make(map[string]int)
	err = clusterstore.WalkSnapshotRecords(ctx, c.PlacementPath, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects}, func(key string, record clusterstore.Record) error {
		id, logical, err := clusterstore.UnscopeKey(key)
		expected, keyErr := chunk.Key(record.Descriptor.RawHash)
		if err != nil || keyErr != nil || expected != logical || record.Descriptor.NamespaceID != id {
			return errors.New("checkpoint placement object has a different namespace")
		}
		if _, ok := inspections[id]; !ok {
			return errors.New("checkpoint placement object belongs to an unknown namespace")
		}
		roots = append(roots, ObjectRoot{Key: key, Record: record})
		keys[key] = len(roots) - 1
		return nil
	})
	if err != nil {
		return nil, err
	}
	placement, err := clusterstore.CheckSnapshot(ctx, c.PlacementPath, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects})
	if err != nil || placement.AppliedSequence != c.Header.DomainApplied["placement"] {
		if err == nil {
			err = errors.New("placement image differs from authority domain sequence")
		}
		return nil, err
	}
	needed := make(map[string]bool)
	for id, inspection := range inspections {
		for _, ref := range inspection.References {
			key, err := chunk.Key(ref.Hash)
			if err == nil {
				key, err = clusterstore.ScopedKey(id, key)
			}
			index, found := keys[key]
			if err != nil || !found {
				return nil, fmt.Errorf("namespace %q reference has no checkpoint placement: %s", id, ref.Hash)
			}
			needed[key] = true
			if !referenceMatchesRecord(ref, roots[index].Record) {
				return nil, fmt.Errorf("namespace %q reference differs from checkpoint placement: %s", id, ref.Hash)
			}
		}
	}
	return referencedRoots(roots, needed), nil
}

func referenceMatchesRecord(ref chunk.Ref, record clusterstore.Record) bool {
	d := record.Descriptor
	return d.RawHash == ref.Hash && d.RawSize == ref.RawSize && d.EncodedSize == ref.StoredSize && d.Codec == ref.Codec &&
		ref.DataVolumeID == record.DataVolumeID && ref.EncodedHash == d.EncodedHash
}

// referencedRoots retains placement order while excluding objects left by failed
// publication or older metadata. All placement records are still validated.
func referencedRoots(roots []ObjectRoot, needed map[string]bool) []ObjectRoot {
	result := make([]ObjectRoot, 0, len(needed))
	for _, root := range roots {
		if needed[root.Key] {
			result = append(result, root)
		}
	}
	return result
}

// validateObjectRoots accepts legacy manifests which listed additional placement
// objects. Every required reference must be listed and every listed object,
// including an extra, must equal the record in the immutable placement image.
func (s Store) validateObjectRoots(ctx context.Context, c Checkpoint, required, listed []ObjectRoot) error {
	byKey := make(map[string]ObjectRoot, len(listed))
	for _, root := range listed {
		if _, exists := byKey[root.Key]; exists {
			return errors.New("duplicate immutable object root")
		}
		byKey[root.Key] = root
	}
	for _, root := range required {
		listed, exists := byKey[root.Key]
		if !exists || !reflect.DeepEqual(listed.Record, root.Record) {
			return errors.New("required reference differs from immutable object root list")
		}
	}
	err := clusterstore.WalkSnapshotRecords(ctx, c.PlacementPath, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects}, func(key string, record clusterstore.Record) error {
		if listed, exists := byKey[key]; exists {
			if !reflect.DeepEqual(listed.Record, record) {
				return errors.New("immutable object root differs from placement image")
			}
			delete(byKey, key)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(byKey) != 0 {
		return errors.New("immutable object root is absent from placement image")
	}
	return nil
}

// Load discovers a checkpoint from its immutable manifest alone. The caller
// may retain Key separately; no online cluster index is required.
func (s Store) Load(ctx context.Context, key string) (Info, error) {
	s, err := s.normalized()
	if err != nil {
		return Info{}, err
	}
	if !cleanRelative(key) || !strings.HasPrefix(key, s.Prefix+"/") {
		return Info{}, errors.New("backup manifest is outside configured prefix")
	}
	name := path.Base(key)
	digest := strings.TrimSuffix(strings.TrimPrefix(name, "manifest-"), ".json")
	if name != "manifest-"+digest+".json" || chunk.ValidateHash(digest) != nil {
		return Info{}, errors.New("invalid checkpoint manifest name")
	}
	r, err := s.Backend.Get(ctx, key)
	if err != nil {
		return Info{}, err
	}
	defer r.Close()
	data, err := io.ReadAll(io.LimitReader(contextReader{ctx, r}, s.MaxManifestBytes+1))
	if err != nil || int64(len(data)) > s.MaxManifestBytes || chunk.Hash(data) != digest {
		return Info{}, errors.New("checkpoint manifest integrity check failed")
	}
	var m Manifest
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&m); err != nil {
		return Info{}, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Info{}, errors.New("trailing checkpoint manifest data")
	}
	if err := s.validateManifest(key, m); err != nil {
		return Info{}, err
	}
	return Info{Key: key, XXH3: digest, Manifest: m}, nil
}

func (s Store) validateManifest(key string, m Manifest) error {
	wantImages := 3
	if m.Header.Scope != nil {
		wantImages = 2
	}
	if m.Version != manifestVersion(m.Header) || !component(m.ID) || m.Created.IsZero() || m.Header.Validate() != nil || len(m.Images) != wantImages || len(m.Objects) > s.MaxObjects {
		return errors.New("invalid or unsupported checkpoint manifest")
	}
	if s.ClusterID != "" && s.ClusterID != m.Header.ClusterID || s.VolumeID != "" && s.VolumeID != m.Header.VolumeID {
		return errors.New("checkpoint identity differs from selection")
	}
	base := path.Join(s.Prefix, m.Header.ClusterID, m.Header.VolumeID, m.ID)
	if path.Dir(key) != base {
		return errors.New("checkpoint manifest path differs from identity")
	}
	seen := make(map[string]bool)
	for _, image := range m.Images {
		if m.Header.Scope != nil && image.Kind == "authority" {
			return errors.New("single namespace backup cannot contain a global authority image")
		}
		if image.Kind != "namespace" && image.Kind != "placement" && image.Kind != "authority" || seen[image.Kind] || image.Size < 1 || image.Size > s.MaxImageBytes || chunk.ValidateHash(image.XXH3) != nil || image.Key != base+"/"+image.Kind+"-"+image.XXH3+".db" {
			return errors.New("invalid checkpoint image descriptor")
		}
		seen[image.Kind] = true
	}
	seen = make(map[string]bool)
	namespaceIDs := map[string]bool{"": true}
	if m.Header.Scope != nil {
		namespaceIDs = map[string]bool{m.Header.Scope.ID: true}
	}
	for _, ns := range m.Header.Namespaces {
		namespaceIDs[ns.ID] = true
	}
	type volumeLayout struct {
		namespace string
		replicas  []clusterstore.Replica
	}
	volumes := make(map[string]volumeLayout)
	for _, root := range m.Objects {
		id, logical, err := clusterstore.UnscopeKey(root.Key)
		expected, keyErr := chunk.Key(root.Record.Descriptor.RawHash)
		if err != nil || keyErr != nil || !cleanRelative(logical) || logical != expected || !namespaceIDs[id] || root.Record.Descriptor.NamespaceID != id || seen[root.Key] || root.Record.Descriptor.Validate(1<<30) != nil || chunk.ValidateHash(root.Record.DataVolumeID) != nil || len(root.Record.Replicas) != clusterstore.Replicas {
			return errors.New("invalid checkpoint object root")
		}
		replicas := append([]clusterstore.Replica(nil), root.Record.Replicas...)
		sort.Slice(replicas, func(i, j int) bool { return replicas[i].NodeID < replicas[j].NodeID })
		for i, replica := range replicas {
			if replica.NodeID == "" || replica.StorageIncarnation == "" || i > 0 && replicas[i-1].NodeID == replica.NodeID {
				return errors.New("invalid checkpoint data volume replica")
			}
		}
		if previous, ok := volumes[root.Record.DataVolumeID]; ok {
			if previous.namespace != id || !reflect.DeepEqual(previous.replicas, replicas) {
				return errors.New("checkpoint data volume has inconsistent replica membership")
			}
		} else {
			volumes[root.Record.DataVolumeID] = volumeLayout{id, replicas}
		}
		seen[root.Key] = true
	}
	return nil
}

func (s Store) List(ctx context.Context) ([]Info, error) {
	s, err := s.normalized()
	if err != nil {
		return nil, err
	}
	objects, err := s.Backend.List(ctx, s.prefix())
	if err != nil {
		return nil, err
	}
	var out []Info
	var invalid error
	for _, object := range objects {
		if !strings.HasPrefix(path.Base(object.Key), "manifest-") || !strings.HasSuffix(object.Key, ".json") {
			continue
		}
		if len(out) >= s.MaxBackups {
			return out, errors.New("backup listing exceeds configured limit")
		}
		info, err := s.Load(ctx, object.Key)
		if err != nil {
			invalid = errors.Join(invalid, fmt.Errorf("manifest %s: %w", object.Key, err))
			continue
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Manifest.Created.Equal(out[j].Manifest.Created) {
			return out[i].Key > out[j].Key
		}
		return out[i].Manifest.Created.After(out[j].Manifest.Created)
	})
	return out, invalid
}

func (s Store) Prune(ctx context.Context) error {
	s, err := s.normalized()
	if err != nil {
		return err
	}
	if s.ClusterID == "" || s.VolumeID == "" {
		// A discovery store may span volumes; retention must never remove an
		// unrelated volume merely because another has newer checkpoints.
		return nil
	}
	backups, err := s.List(ctx)
	if err != nil {
		return err
	}
	counts := make(map[string]int)
	for _, info := range backups {
		kind := "cluster"
		if info.Manifest.Header.Scope != nil {
			kind = "namespace:" + info.Manifest.Header.Scope.ID
		}
		counts[kind]++
		if counts[kind] <= s.Retention {
			continue
		}
		if err := s.Backend.Delete(ctx, info.Key); err != nil && !errors.Is(err, backend.ErrNotFound) {
			return err
		}
		if _, err := s.Backend.Stat(ctx, info.Key); !errors.Is(err, backend.ErrNotFound) {
			if err == nil {
				err = errors.New("pruned backup manifest is still present")
			}
			return err
		}
		for _, image := range info.Manifest.Images {
			if err := s.Backend.Delete(ctx, image.Key); err != nil && !errors.Is(err, backend.ErrNotFound) {
				return err
			}
			if _, err := s.Backend.Stat(ctx, image.Key); !errors.Is(err, backend.ErrNotFound) {
				if err == nil {
					err = errors.New("pruned backup image is still present")
				}
				return err
			}
		}
		if s.Hooks != nil && s.Hooks.AfterPrune != nil {
			if err := s.Hooks.AfterPrune(ctx, info); err != nil {
				return err
			}
		}
	}
	return nil
}
