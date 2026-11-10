package storage

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/lfhy/compactfs/conf"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/diagnostics"
	"github.com/lfhy/compactfs/fs/option"
)

// Export owns a local runtime or a remote file client and its optional local
// diagnostics service. Close drains diagnostics before releasing storage.
type Export struct {
	FileSystem     core.Access
	Description    string
	close          func() error
	mu             sync.Mutex
	closed         bool
	diagnostics    *diagnostics.Server
	diagnosticsErr error
}

// StartDiagnostics opens the local control endpoint after storage is ready.
// Remote clients do not expose local engine snapshots or start a control socket.
func (r *Export) StartDiagnostics(path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return os.ErrClosed
	}
	if r.FileSystem.IsRemote() {
		return nil
	}
	if r.diagnostics != nil {
		return errors.New("diagnostics service already started")
	}
	source, ok := r.FileSystem.(diagnostics.Source)
	if !ok {
		return errors.New("storage does not expose diagnostic snapshots")
	}
	server, err := diagnostics.Listen(path, source)
	if err != nil {
		return err
	}
	r.diagnostics = server
	return nil
}

func (r *Export) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	if r.diagnostics != nil {
		r.diagnosticsErr = r.diagnostics.Close()
		r.diagnostics = nil
	}
	// Preserve the underlying closer's repeat-call behavior rather than caching
	// a second close result in this owner.
	return errors.Join(r.diagnosticsErr, r.close())
}

func OpenExport(opts *Profile) (*Export, error) {
	if opts.remoteServer != "" || opts.remoteCredentials != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		remote, e := clusterfs.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{Server: opts.remoteServer, CredentialsFile: conf.ExpandUser(opts.remoteCredentials), DataRoute: opts.remoteDataRoute}))
		if e != nil {
			return nil, e
		}
		return &Export{FileSystem: remote, Description: "remote", close: remote.Close}, nil
	}
	local, e := Open(opts)
	if e != nil {
		return nil, e
	}
	return &Export{FileSystem: local.FileSystem, Description: local.Codec.Name(), close: local.Close}, nil
}
