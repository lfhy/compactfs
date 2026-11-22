package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// MemberConfig is a serializable leaf namespace. Memory is intentionally
// ephemeral and exists for tests; S3 credentials can use the AWS provider chain.
type MemberConfig struct {
	ID   string   `toml:"id" mapstructure:"id"`
	Type string   `toml:"type" mapstructure:"type"`
	Path string   `toml:"path,omitempty" mapstructure:"path"`
	S3   S3Config `toml:"s3,omitempty" mapstructure:"s3"`
}

type ArrayConfig struct {
	ID           string         `toml:"id" mapstructure:"id"`
	Level        string         `toml:"level" mapstructure:"level"`
	Members      []MemberConfig `toml:"members" mapstructure:"members"`
	DataShards   int            `toml:"data_shards,omitempty" mapstructure:"data_shards"`
	ParityShards int            `toml:"parity_shards,omitempty" mapstructure:"parity_shards"`
	GroupSize    int            `toml:"group_size,omitempty" mapstructure:"group_size"`
	TempDir      string         `toml:"temp_dir,omitempty" mapstructure:"temp_dir"`
	Parallel     int            `toml:"parallel,omitempty" mapstructure:"parallel"`
}

func (c ArrayConfig) options() ArrayOptions {
	o := ArrayOptions{ID: c.ID, Level: c.Level, DataShards: c.DataShards, ParityShards: c.ParityShards, GroupSize: c.GroupSize, TempDir: c.TempDir, Parallel: c.Parallel}
	for _, m := range c.Members {
		o.Members = append(o.Members, ArrayMember{ID: m.ID})
	}
	return o
}

// Validate checks geometry and independent namespaces without touching members.
func (c ArrayConfig) Validate() error {
	if err := ValidateArray(c.options()); err != nil {
		return err
	}
	locations := make(map[string]bool)
	for _, m := range c.Members {
		var location string
		switch strings.ToLower(m.Type) {
		case "local", "disk":
			if m.Path == "" {
				return errors.New("local array member needs path")
			}
			p, err := filepath.Abs(m.Path)
			if err != nil {
				return err
			}
			// Resolve existing ancestors, including symlinked roots.
			p, err = resolveMemberPath(p)
			if err != nil {
				return err
			}
			location = "local:" + p
			for old := range locations {
				if strings.HasPrefix(old, "local:") {
					oldPath := strings.TrimPrefix(old, "local:")
					sep := string(os.PathSeparator)
					if p == oldPath || strings.HasPrefix(p, strings.TrimSuffix(oldPath, sep)+sep) || strings.HasPrefix(oldPath, strings.TrimSuffix(p, sep)+sep) {
						return errors.New("local array members must use separate, non-nested directories")
					}
				}
			}
		case "memory":
			location = "memory:" + m.ID
		case "s3":
			normalized, err := m.S3.normalized()
			if err != nil {
				return err
			}
			location = strings.TrimRight(fmt.Sprintf("s3:%s/%s/%s", strings.TrimRight(normalized.Endpoint, "/"), normalized.Bucket, normalized.Prefix), "/")
			for old := range locations {
				// Nested prefixes would make physical inventories overlap.
				if strings.HasPrefix(old, "s3:") && (strings.HasPrefix(old, location+"/") || strings.HasPrefix(location, old+"/")) {
					return errors.New("S3 array member prefixes must not overlap")
				}
			}
		default:
			return fmt.Errorf("array member %s: type must be local, s3 or memory", m.ID)
		}
		if locations[location] {
			return errors.New("duplicate array member namespace")
		}
		locations[location] = true
	}
	return nil
}

// Open builds independent leaf backends, then checks the persisted array
// identities. It never formats devices or creates an S3 bucket.
func (c ArrayConfig) Open(ctx context.Context) (*Array, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.TempDir != "" {
		if err := os.MkdirAll(c.TempDir, 0o700); err != nil {
			return nil, err
		}
	}
	o := c.options()
	var memberErrors []error
	for i, m := range c.Members {
		var b Backend
		var err error
		switch strings.ToLower(m.Type) {
		case "local", "disk":
			b, err = NewLocal(m.Path)
		case "s3":
			b, err = NewS3(ctx, m.S3)
		case "memory":
			b = NewMemory()
		}
		if err != nil {
			// Existing arrays must still open for degraded reads if a leaf
			// cannot even be constructed (e.g. an inaccessible failed disk).
			failure := fmt.Errorf("open member %s: %w", m.ID, err)
			memberErrors = append(memberErrors, failure)
			b = unavailableArrayMember{failure}
		}
		o.Members[i].Backend = b
	}
	array, err := NewArray(ctx, o)
	if err != nil {
		return nil, errors.Join(append([]error{err}, memberErrors...)...)
	}
	return array, nil
}

// OpenExisting opens an already initialized array without creating temporary
// directories, member roots or superblocks. Missing local roots become
// unavailable members; at least one valid member must carry this exact layout.
func (c ArrayConfig) OpenExisting(ctx context.Context) (*Array, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	o := c.options()
	var memberErrors []error
	for i, m := range c.Members {
		var b Backend
		var err error
		switch strings.ToLower(m.Type) {
		case "local", "disk":
			info, statErr := os.Stat(m.Path)
			if statErr != nil || !info.IsDir() {
				if statErr == nil {
					statErr = fmt.Errorf("array member %s path is not a directory", m.ID)
				}
				err = statErr
			} else {
				b, err = NewLocal(m.Path)
			}
		case "s3":
			b, err = NewS3(ctx, m.S3)
		case "memory":
			b = NewMemory()
		}
		if err != nil {
			failure := fmt.Errorf("open existing member %s: %w", m.ID, err)
			memberErrors = append(memberErrors, failure)
			b = unavailableArrayMember{failure}
		}
		o.Members[i].Backend = b
	}
	array, err := NewExistingArray(ctx, o)
	if err != nil {
		return nil, errors.Join(append([]error{err}, memberErrors...)...)
	}
	return array, nil
}

// A member that failed construction cannot be treated as an empty namespace.
// Reopen the config after fixing its storage/credentials before repairing it.
type unavailableArrayMember struct{ err error }

func (b unavailableArrayMember) Put(context.Context, string, io.Reader, int64) error { return b.err }
func (b unavailableArrayMember) PutImmutable(context.Context, string, io.Reader, int64) error {
	return b.err
}
func (b unavailableArrayMember) Get(context.Context, string) (io.ReadCloser, error) {
	return nil, b.err
}
func (b unavailableArrayMember) Stat(context.Context, string) (Object, error)   { return Object{}, b.err }
func (b unavailableArrayMember) Delete(context.Context, string) error           { return b.err }
func (b unavailableArrayMember) List(context.Context, string) ([]Object, error) { return nil, b.err }
func (b unavailableArrayMember) AcquireOwner(context.Context, string) (OwnerLease, error) {
	return OwnerLease{}, b.err
}
func (b unavailableArrayMember) ReleaseOwner(context.Context, string, OwnerLease) error {
	return b.err
}
func (b unavailableArrayMember) InspectOwner(context.Context, string) (OwnerMarker, error) {
	return OwnerMarker{}, b.err
}
func (b unavailableArrayMember) RemoveOwnerIfUnchanged(context.Context, string, OwnerMarker) error {
	return b.err
}
func (b unavailableArrayMember) ProbeOwnerCleanup(context.Context, string) error { return b.err }

// Resolve the existing ancestor before appending a not-yet-created leaf.
func resolveMemberPath(path string) (string, error) {
	path = filepath.Clean(path)
	var suffix []string
	for {
		resolved, err := filepath.EvalSymlinks(path)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return resolved, nil
		}
		if !os.IsNotExist(err) || filepath.Dir(path) == path {
			return "", err
		}
		suffix = append(suffix, filepath.Base(path))
		path = filepath.Dir(path)
	}
}
