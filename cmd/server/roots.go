package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
)

var backupProtectionBucket = []byte("\x00compactfs-backup-protections-v1")

func (s *namespaceServices) SnapshotVolumes() []clusterbackup.Namespace {
	s.volumeMu.RLock()
	defer s.volumeMu.RUnlock()
	if len(s.Volumes) == 0 && s.Runtime != nil {
		return []clusterbackup.Namespace{{ID: "", VolumeID: s.Runtime.FileSystem.VolumeID(), Format: s.Runtime.FileSystem.Format()}}
	}
	return append([]clusterbackup.Namespace(nil), s.Volumes...)
}

type clusterRoots struct {
	services   *namespaceServices
	engine     meta.Engine
	snapshot   meta.Snapshotter
	store      *clusterstore.Store
	authority  *cm.Authority
	serial     *sync.Mutex
	protection *backupProtectionManager
}

func (r *clusterRoots) generation() string {
	if r.authority == nil {
		return "standalone-quiesced"
	}
	s := r.authority.Status()
	return fmt.Sprintf("%d/%s/%d/%s", s.Epoch, s.Incarnation, s.Applied, s.HeadHash)
}

// capture runs inside file Quiesce and the maintenance serialization gate.
// Only the native image copy holds the authority barrier; remote deletion and
// object transfers never run while that barrier is held.
func (r *clusterRoots) capture(ctx context.Context, includeBackup bool) (clusterstore.GCRoots, error) {
	dir, err := os.MkdirTemp("", ".compactfs-gc-roots-")
	if err != nil {
		return clusterstore.GCRoots{}, err
	}
	defer os.RemoveAll(dir)
	filename := filepath.Join(dir, "namespace.db")
	generation := ""
	copyImage := func() error {
		f, e := os.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			return e
		}
		e = r.snapshot.Snapshot(ctx, f)
		return errors.Join(e, f.Close())
	}
	if r.authority != nil {
		err = r.authority.ViewBarrier(ctx, func(cm.Status) error { generation = r.generation(); return copyImage() })
	} else {
		generation = r.generation()
		err = copyImage()
	}
	if err != nil {
		return clusterstore.GCRoots{}, err
	}
	wanted := map[string]chunk.Ref{}
	roots := map[string]clusterdata.Descriptor{}
	for _, ns := range r.services.SnapshotVolumes() {
		inspection, e := meta.InspectBoltNamespace(ctx, filename, ns.ID)
		if e != nil {
			return clusterstore.GCRoots{}, e
		}
		if inspection.StagedChunks != 0 {
			return clusterstore.GCRoots{}, errors.New("GC roots depend on undrained raw")
		}
		for _, ref := range inspection.References {
			key, e := chunk.Key(ref.Hash)
			if e != nil {
				return clusterstore.GCRoots{}, e
			}
			key, e = clusterstore.ScopedKey(ns.ID, key)
			if e != nil {
				return clusterstore.GCRoots{}, e
			}
			if old, exists := wanted[key]; exists && (old.RawSize != ref.RawSize || old.StoredSize != ref.StoredSize || old.Codec != ref.Codec) {
				return clusterstore.GCRoots{}, errors.New("conflicting namespace/history representations")
			}
			wanted[key] = ref
		}
		if !includeBackup {
			continue
		}
		scope, e := meta.Scope(r.engine, ns.ID)
		if e != nil {
			return clusterstore.GCRoots{}, e
		}
		if e = scope.View(ctx, func(tx meta.ReadTx) error {
			return tx.ForEach(backupProtectionBucket, nil, func(_, v []byte) error {
				var d clusterdata.Descriptor
				if json.Unmarshal(v, &d) != nil || d.NamespaceID != ns.ID || d.Validate(1<<30) != nil {
					return errors.New("invalid persisted backup protection")
				}
				roots[d.ObjectID] = d
				if len(roots) > 100000 {
					return errors.New("backup protection limit reached")
				}
				return ctx.Err()
			})
		}); e != nil {
			return clusterstore.GCRoots{}, e
		}
	}
	if err = r.store.WalkRecords(ctx, func(key string, record clusterstore.Record) error {
		if ref, found := wanted[key]; found {
			d := record.Descriptor
			if d.RawHash != ref.Hash || d.RawSize != ref.RawSize || d.EncodedSize != ref.StoredSize || d.Codec != ref.Codec {
				return errors.New("namespace reference differs from placement representation")
			}
			roots[record.Descriptor.ObjectID] = record.Descriptor
			delete(wanted, key)
		}
		return nil
	}); err != nil {
		return clusterstore.GCRoots{}, err
	}
	if len(wanted) > 0 {
		return clusterstore.GCRoots{}, errors.New("namespace reference missing from placement index")
	}
	result := clusterstore.GCRoots{Generation: generation}
	for _, d := range roots {
		result.Descriptors = append(result.Descriptors, d)
	}
	return result, nil
}

func (r *clusterRoots) protect(ctx context.Context, id string, roots clusterstore.GCRoots) error {
	grouped := map[string][]clusterdata.Descriptor{}
	for _, d := range roots.Descriptors {
		grouped[d.NamespaceID] = append(grouped[d.NamespaceID], d)
	}
	for ns, descriptors := range grouped {
		scope, err := meta.Scope(r.engine, ns)
		if err != nil {
			return err
		}
		for start := 0; start < len(descriptors); start += 256 {
			end := start + 256
			if end > len(descriptors) {
				end = len(descriptors)
			}
			if err = scope.Update(ctx, func(tx meta.Tx) error {
				for _, d := range descriptors[start:end] {
					body, e := json.Marshal(d)
					if e != nil {
						return e
					}
					if e = tx.Put(backupProtectionBucket, []byte(id+"/"+d.ObjectID), body); e != nil {
						return e
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *clusterRoots) backupSource() clusterbackup.Source {
	return clusterbackup.SourceFunc(func(ctx context.Context, dir string) (checkpoint clusterbackup.Checkpoint, err error) {
		unlock, e := acquireMaintenanceSerial(ctx, r.serial)
		if e != nil {
			return checkpoint, e
		}
		defer unlock()
		err = r.services.Files.Quiesce(ctx, func() error {
			roots, e := r.capture(ctx, false)
			if e != nil {
				return e
			}
			id, e := cluster.NewSecret()
			if e != nil {
				return e
			}
			if r.protection == nil {
				return errors.New("backup protection is unavailable")
			}
			if e = r.protection.Begin(ctx, id); e != nil {
				return e
			}
			// Preserve the ID even when pinning or capture fails, so Store's
			// Finish hook can close this publisher's durable lifecycle entry.
			checkpoint.Header.ProtectionID = id
			if e = r.protect(ctx, id, roots); e != nil {
				return e
			}
			runtime := r.services.Runtime
			capture := clusterbackup.CaptureConfig{Authority: r.authority, Namespace: r.snapshot, Placement: r.store, VolumeID: runtime.FileSystem.VolumeID(), Format: runtime.FileSystem.Format(), Namespaces: r.services.SnapshotVolumes()}
			checkpoint, e = capture.Capture(ctx, dir)
			checkpoint.Header.ProtectionID = id
			return e
		})
		return checkpoint, err
	})
}
