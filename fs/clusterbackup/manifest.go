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
	"github.com/lfhy/compactfs/fs/clusterstore"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

const Version = 1
const DefaultPrefix = "cluster/backups"

type Header struct {
	ClusterID     string            `json:"cluster_id"`
	VolumeID      string            `json:"volume_id"`
	Incarnation   string            `json:"incarnation"`
	Epoch         uint64            `json:"epoch"`
	Sequence      uint64            `json:"sequence"`
	HeadHash      string            `json:"head_hash"`
	DomainApplied map[string]uint64 `json:"domain_applied"`
	Format        fsformat.Volume   `json:"format"`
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
	return h.Format.Validate()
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
