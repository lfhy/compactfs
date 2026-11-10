package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

type authReplacementCheckpoint struct {
	Version                                            int
	ClusterID, ReplicaID, PeerID, FenceID, Incarnation string
	Epoch, Sequence, NativeSequence                    uint64
	HeadHash, Digest                                   string
}

// The stopped promotion path owns both source databases throughout capture.
// Exporting the complete current checkpoint avoids replaying a new generation's
// WAL against obsolete JSON bootstrap credentials after disaster recovery.
func writeAuthReplacementCheckpoint(ctx context.Context, directory string, resume bool, cfg cluster.Config, ha, replacement authHAConfig, proof cm.FenceProof, auth *clusterauth.Server, authority *cm.Authority) (authReplacementCheckpoint, error) {
	status := authority.Status()
	if status.Role != cm.Leader || status.Active || status.Ready || status.Pending || status.Committed != status.Applied || status.Last != status.Committed || status.FenceID != proof.ID {
		return authReplacementCheckpoint{}, errors.New("Auth replacement requires a stable inactive fenced leader")
	}
	native, err := auth.AppliedSequence(ctx)
	if err != nil || native != status.DomainApplied["auth"] {
		return authReplacementCheckpoint{}, errors.Join(cm.ErrDiverged, err)
	}
	digest, err := auth.ReplicationDigest(ctx)
	if err != nil {
		return authReplacementCheckpoint{}, err
	}
	checkpoint := authReplacementCheckpoint{Version: 1, ClusterID: cfg.ClusterID, ReplicaID: ha.ReplicaID, PeerID: replacement.ReplicaID, FenceID: proof.ID, Incarnation: ha.Incarnation, Epoch: ha.Epoch, Sequence: status.Applied, NativeSequence: native, HeadHash: status.HeadHash, Digest: digest}
	if err = authCheckpointSafePath(directory); err != nil {
		return checkpoint, err
	}
	if _, err = os.Lstat(directory); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return checkpoint, err
		}
		if !resume {
			return checkpoint, os.ErrExist
		}
		if err = validateAuthReplacementCheckpoint(ctx, directory, checkpoint, cfg, replacement); err != nil {
			return checkpoint, err
		}
		if err = utils.SyncDir(directory); err != nil {
			return checkpoint, err
		}
		return checkpoint, utils.SyncDir(filepath.Dir(directory))
	}
	parent := filepath.Dir(directory)
	if err = utils.MkdirAll(parent, 0700); err != nil {
		return checkpoint, err
	}
	if err = authCheckpointSafePath(parent); err != nil {
		return checkpoint, err
	}
	stage, err := os.MkdirTemp(parent, ".auth-replacement-*")
	if err != nil {
		return checkpoint, err
	}
	defer os.RemoveAll(stage)
	imagePath, walPath := filepath.Join(stage, ".auth.image"), filepath.Join(stage, ".wal.image")
	if err = authWriteImage(imagePath, func(w io.Writer) error { return auth.Snapshot(ctx, w) }); err != nil {
		return checkpoint, err
	}
	if err = authWriteImage(walPath, func(w io.Writer) error { return authority.Export(authCheckpointWriter{ctx, w}) }); err != nil {
		return checkpoint, err
	}
	image, err := os.Open(imagePath)
	if err != nil {
		return checkpoint, err
	}
	err = clusterauth.ReplicaRestoreExactGeneration(ctx, image, filepath.Join(stage, "state.db"), cfg)
	err = errors.Join(err, image.Close())
	if err != nil {
		return checkpoint, err
	}
	wal, err := os.Open(walPath)
	if err != nil {
		return checkpoint, err
	}
	_, err = cm.ReplicaRestoreExactGeneration(authCheckpointReader{ctx, wal}, filepath.Join(stage, "state.db.authority"), cm.RestoreOptions{NodeID: replacement.ReplicaID, PeerNodeID: ha.ReplicaID, Epoch: ha.Epoch, Incarnation: ha.Incarnation, Role: cm.Follower})
	err = errors.Join(err, wal.Close())
	if err != nil {
		return checkpoint, err
	}
	for _, path := range []string{imagePath, walPath} {
		if err = os.Remove(path); err != nil {
			return checkpoint, err
		}
	}
	for _, item := range []struct {
		name  string
		value any
	}{{"auth.json", cfg}, {"ha.json", replacement}, {"promotion.json", checkpoint}} {
		if err = writeAuthHAJSON(filepath.Join(stage, item.name), item.value); err != nil {
			return checkpoint, err
		}
	}
	if err = validateAuthReplacementCheckpoint(ctx, stage, checkpoint, cfg, replacement); err != nil {
		return checkpoint, err
	}
	if err = ctx.Err(); err != nil {
		return checkpoint, err
	}
	if err = utils.SyncDir(stage); err != nil {
		return checkpoint, err
	}
	if err = clusterruntime.PublishDirectory(stage, directory); err != nil {
		return checkpoint, err
	}
	return checkpoint, utils.SyncDir(parent)
}

func validateAuthReplacementCheckpoint(ctx context.Context, directory string, checkpoint authReplacementCheckpoint, cfg cluster.Config, replacement authHAConfig) error {
	for _, path := range []string{directory, filepath.Join(directory, "promotion.json"), filepath.Join(directory, "auth.json"), filepath.Join(directory, "ha.json"), filepath.Join(directory, "state.db"), filepath.Join(directory, "state.db.authority", "authority.db")} {
		if err := authCheckpointSafePath(path); err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if path == directory {
			if !info.IsDir() {
				return errors.New("Auth replacement directory is not a directory")
			}
		} else if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return errors.New("Auth replacement files must be private regular files")
		}
	}
	for _, item := range []struct {
		name  string
		value any
	}{{"promotion.json", checkpoint}, {"auth.json", cfg}, {"ha.json", replacement}} {
		expected, err := json.Marshal(item.value)
		if err != nil {
			return err
		}
		path := filepath.Join(directory, item.name)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if info.Size() > int64(len(expected)+2) {
			return errors.New("Auth replacement config exceeds its checkpoint binding")
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !bytes.Equal(bytes.TrimSpace(body), expected) {
			return errors.New("Auth replacement belongs to another checkpoint or transition")
		}
	}
	copy, err := clusterauth.InspectCheckpoint(ctx, filepath.Join(directory, "state.db"), cfg)
	if err != nil {
		return err
	}
	if copy.Sequence != checkpoint.NativeSequence || copy.Digest != checkpoint.Digest {
		return fmt.Errorf("%w: replacement Auth native checkpoint", cm.ErrDiverged)
	}
	file, err := os.Open(filepath.Join(directory, "state.db.authority", "authority.db"))
	if err != nil {
		return err
	}
	status, inspectErr := cm.InspectRecord(authCheckpointReader{ctx, file})
	if err = errors.Join(inspectErr, file.Close()); err != nil {
		return err
	}
	if status.ClusterID != checkpoint.ClusterID || status.NodeID != replacement.ReplicaID || status.PeerNodeID != checkpoint.ReplicaID || status.Role != cm.Follower || status.Epoch != checkpoint.Epoch || status.Incarnation != checkpoint.Incarnation || status.Active || status.Ready || status.Pending || status.Last != checkpoint.Sequence || status.Committed != checkpoint.Sequence || status.Applied != checkpoint.Sequence || status.DomainApplied["auth"] != checkpoint.NativeSequence || status.HeadHash != checkpoint.HeadHash {
		return fmt.Errorf("%w: replacement Auth journal checkpoint", cm.ErrDiverged)
	}
	return nil
}

func authCheckpointSafePath(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for current := absolute; ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil && info.Mode()&os.ModeSymlink != 0 {
			return errors.New("Auth checkpoint path must not contain symlinks")
		}
		if current == filepath.Dir(current) {
			return nil
		}
	}
}

type authCheckpointReader struct {
	ctx context.Context
	r   io.Reader
}

func (r authCheckpointReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

type authCheckpointWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w authCheckpointWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.w.Write(p)
}
