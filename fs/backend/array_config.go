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
	ID   string     `toml:"id" mapstructure:"id"`
	Type string     `toml:"type" mapstructure:"type"`
	Path string     `toml:"path,omitempty" mapstructure:"path"`
	S3   S3Config   `toml:"s3,omitempty" mapstructure:"s3"`
	SPDK SPDKConfig `toml:"spdk,omitempty" mapstructure:"spdk"`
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
	identities := make(map[string]bool)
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
		case "spdk":
			if err := m.SPDK.Validate(); err != nil {
				return fmt.Errorf("array member %s: %w", m.ID, err)
			}
			socket, err := resolveMemberPath(filepath.Clean(m.SPDK.Socket))
			if err != nil {
				return fmt.Errorf("array member %s socket: %w", m.ID, err)
			}
			location = "spdk:" + socket
			if identity := m.SPDK.ExpectedIdentity; identity != "" {
				if identities[identity] {
					return errors.New("SPDK array members must use independent storage identities")
				}
				identities[identity] = true
			}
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
			return fmt.Errorf("array member %s: type must be local, s3, spdk or memory", m.ID)
		}
		if locations[location] {
			return errors.New("duplicate array member namespace")
		}
		locations[location] = true
	}
	return nil
}

// Open builds independent leaf backends, then checks the persisted array
// identities. The caller owns the returned Array and must Close it after all
// users stop. It never formats SPDK devices or creates an S3 bucket.
func (c ArrayConfig) Open(ctx context.Context) (_ *Array, resultErr error) {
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
	var owned []io.Closer
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, closeArrayMembers(owned))
		}
	}()
	identities := make(map[string]bool)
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
		case "spdk":
			var client *SPDK
			client, err = NewSPDK(ctx, m.SPDK)
			if errors.Is(err, errSPDKIdentityMismatch) {
				return nil, fmt.Errorf("open member %s: %w", m.ID, err)
			}
			if err == nil {
				owned = append(owned, client)
				identity := client.StorageIdentity()
				if identities[identity] {
					return nil, errors.New("SPDK array members resolve to the same storage identity")
				}
				identities[identity] = true
				b = client
			}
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
	array.ownedMembers = owned
	return array, nil
}

// Close releases only clients created by ArrayConfig.Open. NewArray continues
// to borrow its members. Stop all requests and close Get streams before Close.
// Repeated and concurrent calls close each owned client exactly once.
func (a *Array) Close() error {
	a.closeOnce.Do(func() { a.closeErr = closeArrayMembers(a.ownedMembers) })
	return a.closeErr
}

func closeArrayMembers(members []io.Closer) error {
	var result error
	for i := len(members) - 1; i >= 0; i-- {
		result = errors.Join(result, members[i].Close())
	}
	return result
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
