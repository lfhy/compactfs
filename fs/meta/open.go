package meta

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	EngineAuto   = "auto"
	EngineBolt   = "bbolt"
	EnginePebble = "pebble"
	EngineNative = "native"
)

// Options selects an on-disk engine. Auto recognizes an existing file as bbolt
// and native/Pebble directories by format; a missing path defaults to bbolt.
// Selection never converts existing data. Use Migrate or Import for conversion.
type Options struct {
	Path         string
	Engine       string
	CacheBytes   int64 // Pebble block cache, not total RSS; zero selects 128 MiB
	SyncPolicy   SyncPolicy
	SyncInterval time.Duration
}

func NormalizeEngine(engine string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(engine)) {
	case "", EngineAuto:
		return EngineAuto, nil
	case EngineBolt:
		return EngineBolt, nil
	case EnginePebble:
		return EnginePebble, nil
	case EngineNative:
		return EngineNative, nil
	default:
		return "", fmt.Errorf("metadata engine must be auto, bbolt, pebble or native: %q", engine)
	}
}

func (o Options) Kind() (string, error) {
	kind, err := NormalizeEngine(o.Engine)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(o.Path) == "" || o.CacheBytes < 0 || o.SyncInterval < 0 {
		return "", errors.New("metadata path required; cache and interval must not be negative")
	}
	o.Path = filepath.Clean(o.Path)
	info, err := os.Lstat(o.Path)
	if errors.Is(err, os.ErrNotExist) {
		if kind == EngineAuto {
			kind = EngineBolt
		}
		return kind, nil
	}
	if err != nil {
		return "", err
	}
	detected := EngineBolt
	if info.IsDir() {
		detected = EnginePebble
		if kind == EngineNative {
			entries, err := os.ReadDir(o.Path)
			if err != nil {
				return "", err
			}
			if len(entries) == 0 {
				return EngineNative, nil
			}
		}
		native, err := isNativeDirectory(o.Path)
		if err != nil {
			return "", err
		}
		if native {
			detected = EngineNative
		}
	} else if !info.Mode().IsRegular() {
		return "", errors.New("metadata must be a regular file or database directory")
	}
	if kind != EngineAuto && kind != detected {
		return "", fmt.Errorf("metadata path is %s, requested %s; migrate to a new path to switch engines", detected, kind)
	}
	return detected, nil
}

// Open preserves the shared namespace/chunk schema across engine choices.
func Open(options Options) (Engine, error) {
	kind, err := options.Kind()
	if err != nil {
		return nil, err
	}
	if options.SyncPolicy > SyncNever {
		return nil, errors.New("unknown metadata sync policy")
	}
	options.Path = filepath.Clean(options.Path)
	if kind == EngineNative {
		return OpenNative(options.Path, NativeOptions{SyncPolicy: options.SyncPolicy, SyncInterval: options.SyncInterval})
	}
	if kind == EnginePebble {
		return OpenPebble(options.Path, PebbleOptions{CacheBytes: options.CacheBytes, SyncPolicy: options.SyncPolicy, SyncInterval: options.SyncInterval})
	}
	return OpenBolt(options.Path, BoltOptions{SyncPolicy: options.SyncPolicy, SyncInterval: options.SyncInterval})
}

// EngineName describes a production engine; injected implementations may return
// their own name through this optional interface.
func EngineName(engine Engine) string {
	if named, ok := engine.(interface{ Name() string }); ok {
		return named.Name()
	}
	return "custom"
}

func (*BoltEngine) Name() string { return EngineBolt }

// BucketReadTx enumerates all bucket names, including extension records which
// must survive exports even when not interpreted by the current namespace.
type BucketReadTx interface {
	Buckets(func(bucket []byte) error) error
}
