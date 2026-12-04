package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	lfhflag "github.com/lfhy/flag"
)

// authMigrationSourceCommand consumes operator-selected offline evidence. Its
// SHA/schema checks do not authenticate an external producer, install a fence,
// drain any live owner, connect to a server, or authorize target serving.
type authMigrationSourceCommand struct {
	action, config, captureFile, out string
	timeout                          time.Duration
}

func (c *authMigrationSourceCommand) Init(args ...string) error {
	if len(args) == 0 || args[0] != "checkpoint" {
		return errors.New("auth migration-source requires checkpoint")
	}
	c.action = args[0]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("cpfs auth migration-source checkpoint", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "auth.migration_source", "credentials", "", "exact auth.json signing identity; local input only")
	f.StringConfigVar(&c.captureFile, "capture-file", "auth.migration_source", "capture_file", "", "canonical bounded auth source-capture file")
	f.StringConfigVar(&c.out, "out", "auth.migration_source", "out", "", "new mode-0600 checkpoint DB; parent must already exist")
	f.DurationConfigVar(&c.timeout, "timeout", "auth.migration_source", "timeout", 2*time.Minute, "whole local checkpoint deadline")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if len(f.Args()) != 0 || c.config == "" || c.captureFile == "" || c.out == "" || c.timeout <= 0 {
		return errors.New("checkpoint requires --cluster-config, --capture-file, --out and positive --timeout; no positional arguments")
	}
	return nil
}

func (c *authMigrationSourceCommand) Run(...string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return c.run(ctx, os.Stdout)
}

type authMigrationSourceCheckpointSummary struct {
	Version           uint32                 `json:"version"`
	CaptureSHA256     string                 `json:"capture_sha256"`
	SourceImageSHA256 string                 `json:"source_image_sha256"`
	NativeApplied     uint64                 `json:"native_applied"`
	SourceCut         authority.MigrationCut `json:"source_cut"`
}

func (c *authMigrationSourceCommand) run(ctx context.Context, output io.Writer) error {
	if ctx == nil || output == nil || c.action != "checkpoint" || c.config == "" || c.captureFile == "" || c.out == "" || c.timeout <= 0 {
		return errors.New("invalid auth source-checkpoint invocation")
	}
	call, stop := context.WithTimeout(ctx, c.timeout)
	defer stop()
	// Reject every existing output and symlinked/missing parent BEFORE reading
	// any credential or capture. The native publisher repeats no-replace checks.
	path, err := validateAuthMigrationSourceOutput(call, c.out)
	if err != nil {
		return err
	}
	cfg, err := readAuthMigrationSourceIdentity(call, conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	raw, err := readAuthMigrationSourceRegular(call, conf.ExpandUser(c.captureFile), authority.SourceCaptureMaxJSONBytes)
	if err != nil {
		return authMigrationSourceReadError(call, "invalid bounded source-capture file")
	}
	capture, err := authority.DecodeMigrationSourceCapture(raw)
	if err != nil {
		return errors.New("invalid source-capture evidence")
	}
	canonical, err := authority.MarshalMigrationSourceCapture(capture)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("source-capture evidence must contain exact canonical bytes")
	}
	if capture.AuthorityService != "auth" {
		return errors.New("source-checkpoint requires auth source-capture evidence")
	}
	image, err := authority.DecodeAuthoritySnapshotImage(capture.SourceImage)
	if err != nil {
		return errors.New("invalid source Authority image")
	}
	if cfg.ClusterID != capture.Authority.Source.ClusterID {
		return errors.New("source capture and Auth cluster differ")
	}
	if _, err := validateAuthMigrationSourceOutput(call, path); err != nil {
		return err
	}
	info, err := clusterauth.MaterializeAuthorityCheckpoint(call, image, path, cfg)
	if err != nil {
		return authMigrationSourceReadError(call, "Auth source-checkpoint materialization failed")
	}
	// Materialization may already have published a durable secret-bearing DB.
	// Any later cancellation or stdout error retains it; never remove this path.
	if err := call.Err(); err != nil {
		return err
	}
	summary := authMigrationSourceCheckpointSummary{Version: 1, CaptureSHA256: capture.SHA256,
		SourceImageSHA256: capture.SourceImageSHA256, NativeApplied: info.Sequence, SourceCut: capture.Authority.Source}
	line, err := json.Marshal(summary)
	if err != nil {
		return errors.New("encode source-checkpoint summary")
	}
	line = append(line, '\n')
	n, err := output.Write(line)
	if err != nil {
		return err
	}
	if n != len(line) {
		return io.ErrShortWrite
	}
	return call.Err()
}

func authMigrationSourceReadError(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Input errors are deliberately sanitized: unknown JSON fields and native
	// decode errors must not echo operator-selected secret-bearing payloads.
	return errors.New(message)
}

func readAuthMigrationSourceIdentity(ctx context.Context, path string) (cluster.Config, error) {
	var zero cluster.Config
	raw, err := readAuthMigrationSourceRegular(ctx, path, 1<<20)
	if err != nil {
		return zero, authMigrationSourceReadError(ctx, "invalid bounded Auth identity file")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var cfg cluster.Config
	if err := decoder.Decode(&cfg); err != nil {
		return zero, errors.New("invalid Auth identity JSON")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return zero, errors.New("Auth identity must contain exactly one JSON value")
	}
	if err := cfg.Validate(); err != nil || cfg.Role != "auth" || cfg.NodeID != clusterauth.NodeID {
		return zero, errors.New("exact Auth role identity required")
	}
	return cfg, ctx.Err()
}

func validateAuthMigrationSourceOutput(ctx context.Context, value string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if value == "" {
		return "", errors.New("checkpoint output path required")
	}
	path, err := filepath.Abs(conf.ExpandUser(value))
	if err != nil {
		return "", errors.New("invalid checkpoint output path")
	}
	if err := authMigrationSourceExistingPath(filepath.Dir(path)); err != nil {
		return "", errors.New("checkpoint parent must exist without symlinks")
	}
	parent, err := os.Lstat(filepath.Dir(path))
	if err != nil || !parent.IsDir() {
		return "", errors.New("checkpoint parent must be an existing directory")
	}
	if _, err := os.Lstat(path); err == nil {
		return "", errors.New("checkpoint output path already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", errors.New("invalid checkpoint output path")
	}
	return path, ctx.Err()
}

// This is a local path preflight, not a filesystem adversary fence. The native
// API owns exclusive final publication; callers still need trusted directories.
func authMigrationSourceExistingPath(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for current := absolute; ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return errors.New("source-checkpoint paths must not contain symlinks")
		}
		if current == filepath.Dir(current) {
			return nil
		}
	}
}

func readAuthMigrationSourceOpened(ctx context.Context, file *os.File, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	before, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if maxBytes <= 0 || !before.Mode().IsRegular() || before.Size() <= 0 || before.Size() > maxBytes {
		return nil, errors.New("source-checkpoint input must be a bounded regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(authCheckpointReader{ctx: ctx, r: file}, maxBytes+1))
	if err != nil {
		return nil, err
	}
	after, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !after.Mode().IsRegular() || before.Size() != after.Size() || int64(len(raw)) != after.Size() ||
		len(raw) == 0 || int64(len(raw)) > maxBytes || !before.ModTime().Equal(after.ModTime()) {
		return nil, errors.New("source-checkpoint input changed during read")
	}
	return raw, ctx.Err()
}
