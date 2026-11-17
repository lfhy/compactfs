package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/lfhy/compactfs/fs/meta"
)

// The intent resides outside both exchanged databases and the stable path.lock.
// Job is a sibling directory created by this store; database inside it becomes
// the retained old database after the one atomic exchange. No second rename is
// needed, and post-exchange code must never remove Job.
type replicaInstallIntent struct {
	Version       int                        `json:"version"`
	Home          EventualHome               `json:"home"`
	Kind          string                     `json:"engine"`
	Info          meta.MutationSnapshotInfo  `json:"info"`
	Job           string                     `json:"job"`
	Before        meta.MutationPosition      `json:"before"`
	BeforeReceipt *meta.MutationSnapshotInfo `json:"before_receipt,omitempty"`
}

func (e *ReplicaStore) intentPath() string { return e.config.Options.Path + ".snapshot-install.json" }
func (e *ReplicaStore) jobPrefix() string {
	return "." + filepath.Base(e.config.Options.Path) + ".snapshot-"
}

func (e *ReplicaStore) writeIntent(intent replicaInstallIntent) (err error) {
	encoded, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	parent := filepath.Dir(e.config.Options.Path)
	f, err := os.CreateTemp(parent, ".compactfs-replica-intent-*")
	if err != nil {
		return err
	}
	temporary := f.Name()
	defer func() {
		if temporary != "" {
			err = errors.Join(err, os.Remove(temporary))
		}
	}()
	_, writeErr := f.Write(encoded)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	// Link publishes a complete 0600 file without replacing a pending intent.
	if err := os.Link(f.Name(), e.intentPath()); err != nil {
		return err
	}
	if err := os.Remove(temporary); err != nil {
		return err
	}
	temporary = ""
	return e.ops.syncDir(parent)
}

func (e *ReplicaStore) readIntent() (*replicaInstallIntent, error) {
	stat, err := os.Lstat(e.intentPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Size() <= 0 || stat.Size() > 64<<10 {
		return nil, errors.New("invalid replica snapshot install intent")
	}
	encoded, err := os.ReadFile(e.intentPath())
	if err != nil {
		return nil, err
	}
	var intent replicaInstallIntent
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&intent); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing replica snapshot install intent data")
	}
	if intent.Version != 1 || intent.Info.Validate() != nil || intent.Home != eventualHome(e.config.Home) || (EventualHome{intent.Info.Domain, intent.Info.HomeIncarnation, intent.Info.HomeEpoch}) != intent.Home || intent.Before.HomeIncarnation != intent.Home.HomeIncarnation || intent.Before.HomeEpoch != intent.Home.HomeEpoch || intent.Before.Sequence > intent.Info.Sequence || filepath.Base(intent.Job) != intent.Job || !strings.HasPrefix(intent.Job, e.jobPrefix()) || len(intent.Job) <= len(e.jobPrefix()) {
		return nil, errors.Join(meta.ErrHomeEpoch, errors.New("invalid or foreign replica snapshot install intent"))
	}
	if intent.Kind != meta.EngineNative && intent.Kind != meta.EngineBolt || e.config.Options.Engine != meta.EngineAuto && e.config.Options.Engine != intent.Kind {
		return nil, errors.New("replica snapshot intent engine differs from configuration")
	}
	if intent.BeforeReceipt != nil && (intent.BeforeReceipt.Validate() != nil || (EventualHome{intent.BeforeReceipt.Domain, intent.BeforeReceipt.HomeIncarnation, intent.BeforeReceipt.HomeEpoch}) != intent.Home || intent.BeforeReceipt.Sequence > intent.Before.Sequence || *intent.BeforeReceipt == intent.Info) {
		return nil, meta.ErrMutationSnapshot
	}
	return &intent, nil
}

func (e *ReplicaStore) openExisting(path, kind string) (meta.Engine, error) {
	stat, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() && !stat.IsDir() || stat.Mode().IsRegular() && stat.Size() == 0 {
		return nil, errors.New("recovery requires an existing metadata database")
	}
	options := e.config.Options
	options.Path, options.Engine = path, meta.EngineAuto
	detected, err := options.Kind() // Read-only detection, without native's empty-directory initialization exception.
	if err != nil {
		return nil, err
	}
	if detected != kind {
		return nil, fmt.Errorf("snapshot recovery database is %s, expected %s", detected, kind)
	}
	options.Engine = kind
	return e.ops.open(options)
}

func (e *ReplicaStore) syncPublication(job string) error {
	return errors.Join(e.ops.syncDir(job), e.ops.syncDir(filepath.Dir(e.config.Options.Path)))
}

func (e *ReplicaStore) clearIntent() error {
	if err := os.Remove(e.intentPath()); err != nil {
		return err
	}
	return e.ops.syncDir(filepath.Dir(e.config.Options.Path))
}

func (e *ReplicaStore) abort(intent replicaInstallIntent) error {
	job := filepath.Join(filepath.Dir(e.config.Options.Path), intent.Job)
	if stat, err := os.Lstat(job); err == nil {
		if !stat.IsDir() {
			return errors.New("replica snapshot job is not an owned directory")
		}
		if err := os.RemoveAll(job); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return e.clearIntent()
}

func (e *ReplicaStore) recover(ctx context.Context) (err error) {
	intent, err := e.readIntent()
	if err != nil || intent == nil {
		return err
	}
	// Do not call normal Open first: missing active/candidate paths must not
	// become freshly initialized databases that conceal a partial installation.
	base, err := e.openExisting(e.config.Options.Path, intent.Kind)
	if err != nil {
		return fmt.Errorf("recover replica snapshot active database: %w", err)
	}
	defer func() {
		if base != nil {
			err = errors.Join(err, base.Close())
		}
	}()
	if err := base.(meta.Syncer).Sync(ctx); err != nil {
		return err
	}
	position, receipt, err := e.state(ctx, base)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	closed := base
	base = nil
	if err := closed.Close(); err != nil {
		return err
	}
	if receipt != nil && *receipt == intent.Info && position.Sequence >= intent.Info.Sequence {
		// The exchange already happened. Never swap back or delete Job, even
		// when opening/syncing the new engine failed in the previous process.
		job := filepath.Join(filepath.Dir(e.config.Options.Path), intent.Job)
		stat, err := os.Lstat(job)
		if err != nil || !stat.IsDir() {
			return errors.Join(errors.New("retained replica database directory unavailable"), err)
		}
		if err := e.syncPublication(job); err != nil {
			return err
		}
		e.config.Options.Engine = intent.Kind
		return e.clearIntent()
	}
	beforeReceipt := receipt == nil && intent.BeforeReceipt == nil || receipt != nil && intent.BeforeReceipt != nil && *receipt == *intent.BeforeReceipt
	if !beforeReceipt || position.Sequence < intent.Before.Sequence {
		return errors.New("replica snapshot recovery cannot identify the active database; retaining all paths")
	}
	// An unchanged old receipt (possibly with a newer tail) identifies a
	// pre-exchange abort. The candidate may be absent or partial; never open it.
	e.config.Options.Engine = intent.Kind
	return e.abort(*intent)
}
