// Package clusterbackup publishes coordinated authority, namespace and placement
// checkpoints to an independent backend and restores them only while offline.
package clusterbackup

import (
	"context"
	"errors"
	"io"
	"path"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterstore"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

const Version = 1
const NamespaceVersion = 2
const SingleNamespaceVersion = 3
const DefaultPrefix = "cluster/backups"

// Namespace identifies one independently scoped volume in the shared image.
// Empty Name/ID is the default namespace; root is only its external alias.
type Namespace struct {
	Name     string          `json:"name"`
	ID       string          `json:"id"`
	VolumeID string          `json:"volume_id"`
	Format   fsformat.Volume `json:"format"`
}

type Header struct {
	ClusterID     string            `json:"cluster_id"`
	VolumeID      string            `json:"volume_id"`
	Incarnation   string            `json:"incarnation"`
	Epoch         uint64            `json:"epoch"`
	Sequence      uint64            `json:"sequence"`
	HeadHash      string            `json:"head_hash"`
	DomainApplied map[string]uint64 `json:"domain_applied"`
	Format        fsformat.Volume   `json:"format"`
	Namespaces    []Namespace       `json:"namespaces,omitempty"`
	Scope         *Namespace        `json:"scope,omitempty"`
	ProtectionID  string            `json:"protection_id,omitempty"`
}

// Checkpoint paths belong to the private directory supplied to Capture. The
// source must freeze mutations, drain backend writes, cross the authority
// barrier and capture all three images at Header.Sequence before returning.
type Checkpoint struct {
	Header        Header
	NamespacePath string
	PlacementPath string
	AuthorityPath string
}

type Source interface {
	Capture(context.Context, string) (Checkpoint, error)
}

type SourceFunc func(context.Context, string) (Checkpoint, error)

func (f SourceFunc) Capture(ctx context.Context, dir string) (Checkpoint, error) {
	return f(ctx, dir)
}

type Image struct {
	Kind string `json:"kind"`
	Key  string `json:"key"`
	Size int64  `json:"size"`
	XXH3 string `json:"xxh3_128"`
}

type ObjectRoot struct {
	Key    string              `json:"key"`
	Record clusterstore.Record `json:"record"`
}

type Manifest struct {
	Version int          `json:"version"`
	ID      string       `json:"id"`
	Created time.Time    `json:"created"`
	Header  Header       `json:"header"`
	Images  []Image      `json:"images"`
	Objects []ObjectRoot `json:"objects"`
}

type Info struct {
	Key      string   `json:"key"`
	XXH3     string   `json:"xxh3_128"`
	Manifest Manifest `json:"manifest"`
}

func component(s string) bool {
	if s == "" || s == "." || s == ".." || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

func cleanRelative(s string) bool {
	return s != "" && s != "." && s != ".." && path.Clean(s) == s && !strings.HasPrefix(s, "/") && !strings.HasPrefix(s, "../") && !strings.ContainsAny(s, "\\\x00")
}

func (h Header) Validate() error {
	if h.ProtectionID != "" && !component(h.ProtectionID) {
		return errors.New("invalid backup protection identity")
	}
	if !component(h.ClusterID) || !component(h.Incarnation) || chunk.ValidateHash(h.VolumeID) != nil || h.Epoch == 0 {
		return errors.New("invalid cluster checkpoint identity")
	}
	if h.Sequence != 0 && chunk.ValidateHash(h.HeadHash) != nil || h.Sequence == 0 && h.HeadHash != "" {
		return errors.New("invalid checkpoint authority head")
	}
	if len(h.DomainApplied) > 32 {
		return errors.New("too many authority domains in checkpoint")
	}
	for domain, seq := range h.DomainApplied {
		if !component(domain) || seq > h.Sequence {
			return errors.New("invalid checkpoint domain sequence")
		}
	}
	if err := h.Format.Validate(); err != nil {
		return err
	}
	if h.Scope != nil {
		ns := h.Scope
		name, err := cluster.CanonicalNamespace(ns.Name)
		if err != nil || name != ns.Name || !cluster.ValidNamespaceID(ns.ID) || (ns.Name == "") != (ns.ID == "") || ns.VolumeID != h.VolumeID || ns.Format != h.Format || len(h.Namespaces) != 0 {
			return errors.New("invalid single namespace checkpoint scope")
		}
		return nil
	}
	if len(h.Namespaces) > 64 {
		return errors.New("too many namespaces in checkpoint")
	}
	names, ids, volumes := map[string]bool{}, map[string]bool{}, map[string]bool{}
	root := false
	for _, ns := range h.Namespaces {
		name, err := cluster.CanonicalNamespace(ns.Name)
		if err != nil || name != ns.Name || names[ns.Name] || ids[ns.ID] || volumes[ns.VolumeID] || !cluster.ValidNamespaceID(ns.ID) || chunk.ValidateHash(ns.VolumeID) != nil || ns.Format.Validate() != nil || (ns.Name == "") != (ns.ID == "") {
			return errors.New("invalid or duplicate namespace checkpoint identity")
		}
		names[ns.Name], ids[ns.ID], volumes[ns.VolumeID] = true, true, true
		if ns.ID == "" {
			root = true
			if ns.VolumeID != h.VolumeID || ns.Format != h.Format {
				return errors.New("default namespace differs from checkpoint header")
			}
		}
	}
	if len(h.Namespaces) > 0 && !root {
		return errors.New("namespace checkpoint omits the default namespace")
	}
	return nil
}

func manifestVersion(h Header) int {
	if h.Scope != nil {
		return SingleNamespaceVersion
	}
	if len(h.Namespaces) > 0 {
		return NamespaceVersion
	}
	return Version
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
