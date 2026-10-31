package codecworker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

type ProcessOptions struct {
	// Binary implements the "worker" subcommand. Empty uses this executable.
	Binary string
	Args   []string
	Log    io.Writer
	// Config is private TOML configuration for the worker. Older workers can
	// ignore new keys while continuing to accept the existing --config flag.
	Config []byte
}

// Process supervises a worker at a private socket. Re-exec always resolves the
// configured path again, so an atomically replaced binary is picked up after
// the old worker exits. It never owns backend data or namespace metadata.
type Process struct {
	Socket string
	dir    string
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func StartProcess(options ProcessOptions) (*Process, error) {
	options.Args = append([]string(nil), options.Args...)
	if options.Binary == "" {
		var err error
		options.Binary, err = os.Executable()
		if err != nil {
			return nil, err
		}
	}
	if options.Log == nil {
		options.Log = io.Discard
	}
	// Resolve once but execute this path on every restart, without keeping an
	// open executable FD which would pin an obsolete worker version.
	binary, err := exec.LookPath(options.Binary)
	if err != nil {
		return nil, err
	}
	options.Binary, err = filepath.Abs(binary)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "compactfs-worker-")
	if err != nil {
		return nil, err
	}
	if len(options.Config) > 0 {
		path := filepath.Join(dir, "config.toml")
		if err := os.WriteFile(path, options.Config, 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return nil, err
		}
		options.Args = append([]string{"--config", path}, options.Args...)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Process{Socket: filepath.Join(dir, "codec.sock"), dir: dir,
		cancel: cancel, done: make(chan struct{})}
	go p.supervise(ctx, options)
	return p, nil
}

func (p *Process) Close() error {
	if p == nil {
		return nil
	}
	p.once.Do(p.cancel)
	<-p.done
	return os.RemoveAll(p.dir)
}

func (p *Process) supervise(ctx context.Context, options ProcessOptions) {
	defer close(p.done)
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		// The inherited pipe becomes EOF if the mount dies, including SIGKILL.
		// It avoids leaving an orphan worker and does not depend on the lifetime
		// of the Go runtime thread that happened to fork/exec the child.
		reader, writer, err := os.Pipe()
		if err != nil {
			fmt.Fprintf(options.Log, "codec worker pipe: %v\n", err)
			return
		}
		args := append([]string{"worker", "--socket", p.Socket, "--parent-fd", "3"}, options.Args...)
		command := exec.Command(options.Binary, args...)
		command.ExtraFiles = []*os.File{reader}
		command.Stdout, command.Stderr = options.Log, options.Log
		err = command.Start()
		_ = reader.Close()
		if err == nil {
			started := time.Now()
			wait := make(chan error, 1)
			go func() { wait <- command.Wait() }()
			select {
			case err = <-wait:
				if time.Since(started) > time.Second {
					backoff = 100 * time.Millisecond
				}
			case <-ctx.Done():
				_ = writer.Close()
				select {
				case <-wait:
				case <-time.After(5 * time.Second):
					_ = command.Process.Kill()
					<-wait
				}
				return
			}
		}
		_ = writer.Close()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("worker exited")
		}
		fmt.Fprintf(options.Log, "codec worker restarting: %v\n", err)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if backoff < time.Second {
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		}
	}
}
