package backup

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

// CaptureConfig captures three images at one authority barrier. The caller
// must already hold the shared file server's quiesce gate and have completed
// backend drain. Wrap this in SourceFunc to acquire that outer gate, returning
// before Store.Create uploads any image to the backup backend.
type CaptureConfig struct {
	Authority  *clustermeta.Authority
	Namespace  meta.Snapshotter
	Placement  *clusterstore.Store
	VolumeID   string
	Format     fsformat.Volume
	Namespaces []Namespace
}

func (c CaptureConfig) Capture(ctx context.Context, directory string) (checkpoint Checkpoint, err error) {
	if c.Authority == nil || c.Namespace == nil || c.Placement == nil {
		return checkpoint, errors.New("authority, namespace and placement snapshot sources required")
	}
	err = c.Authority.ViewBarrier(ctx, func(status clustermeta.Status) error {
		checkpoint = Checkpoint{
			Header:        Header{ClusterID: status.ClusterID, VolumeID: c.VolumeID, Incarnation: status.Incarnation, Epoch: status.Epoch, Sequence: status.Applied, HeadHash: status.HeadHash, DomainApplied: status.DomainApplied, Format: c.Format, Namespaces: append([]Namespace(nil), c.Namespaces...)},
			NamespacePath: filepath.Join(directory, "namespace.db"), PlacementPath: filepath.Join(directory, "placement.db"), AuthorityPath: filepath.Join(directory, "authority.db"),
		}
		if err := checkpoint.Header.Validate(); err != nil {
			return err
		}
		write := func(filename string, snapshot func(io.Writer) error) error {
			file, err := os.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			err = snapshot(file)
			if err == nil {
				err = file.Sync()
			}
			return errors.Join(err, file.Close())
		}
		if err := write(checkpoint.NamespacePath, func(w io.Writer) error { return c.Namespace.Snapshot(ctx, w) }); err != nil {
			return err
		}
		if err := write(checkpoint.PlacementPath, func(w io.Writer) error { return c.Placement.Snapshot(ctx, w) }); err != nil {
			return err
		}
		return write(checkpoint.AuthorityPath, c.Authority.Export)
	})
	return checkpoint, err
}
