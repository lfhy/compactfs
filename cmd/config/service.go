package config

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"

	lfhflag "github.com/lfhy/flag"
)

// ServiceConfig selects the service's public and port-instance configuration.
// Construction does not read files. Port/PublicPath/InstancePath reflect the
// final selection after Select or Parse; the caller owns the actual flags and
// their values.
type ServiceConfig struct {
	Port         int
	GlobalPath   string
	PublicPath   string
	InstancePath string
	kind         string
	defaultPort  int
}

// ServiceInstancePath returns ~/.compactfs/KIND-PORT.toml; gw maps to gateway.
func ServiceInstancePath(kind string, port int) (string, error) {
	if kind == "gw" {
		kind = "gateway"
	}
	switch kind {
	case "gateway", "auth", "meta", "data", "compress":
	default:
		return "", fmt.Errorf("unknown service kind %q", kind)
	}
	if port < 1 || port > 65535 {
		return "", errors.New("service port must be in 1..65535")
	}
	global, err := DefaultPath()
	if err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(global), fmt.Sprintf("%s-%d.toml", kind, port)), nil
}

// NewServiceConfig records one invocation's paths and defaults without parsing
// options or loading files. Register all flags before calling Parse.
func NewServiceConfig(kind string, defaultPort int) (*ServiceConfig, error) {
	global, err := DefaultPath()
	if err != nil {
		return nil, err
	}
	instance, err := ServiceInstancePath(kind, defaultPort)
	if err != nil {
		return nil, err
	}
	if kind == "gw" {
		kind = "gateway"
	}
	return &ServiceConfig{Port: defaultPort, GlobalPath: global, PublicPath: filepath.Join(filepath.Dir(global), kind+".toml"), InstancePath: instance, kind: kind, defaultPort: defaultPort}, nil
}

// ServiceFlagSet creates an unparsed FlagSet and its deferred service selector.
func ServiceFlagSet(kind string, defaultPort int) (*lfhflag.FlagSet, *ServiceConfig, error) {
	info, err := NewServiceConfig(kind, defaultPort)
	if err != nil {
		return nil, nil, err
	}
	f := lfhflag.NewFlagSet("compactfs "+kind, lfhflag.ContinueOnError)
	f.ConfigFiles().Name("config").Alias("c")
	return f, info, nil
}

// Select resolves this invocation's port and paths without parsing or changing
// schema's values. Register all flags on schema first. This allows supervisors
// to select configuration using child options, then parse only their own flags.
// An instance cannot redirect to another port; help skips file loading.
func (i *ServiceConfig) Select(schema *lfhflag.FlagSet, args []string) error {
	booleans := booleanFlags(schema)
	if !helpRequested(args, booleans) {
		selector := lfhflag.NewFlagSet("compactfs service config", lfhflag.ContinueOnError)
		selector.SetOutput(io.Discard)
		selector.ConfigFiles(i.GlobalPath, i.PublicPath).Name("config").Alias("c")
		selector.IntConfigVar(&i.Port, "port", i.kind, "port", i.defaultPort, "instance port")
		if err := selector.Parse(selectionArguments(args, booleans, true)); err != nil {
			return err
		}
		disabled := false
		selector.Visit(func(flag *lfhflag.Flag) {
			if flag.Name == "config" && flag.Value.String() == "" {
				disabled = true
			}
		})
		var err error
		i.InstancePath, err = ServiceInstancePath(i.kind, i.Port)
		if err != nil {
			return err
		}
		if !disabled {
			reader := lfhflag.NewFlagSet("compactfs instance selector", lfhflag.ContinueOnError)
			reader.SetOutput(io.Discard)
			reader.ConfigFile(i.InstancePath)
			var instancePort int
			reader.IntConfigVar(&instancePort, "port", i.kind, "port", i.Port, "instance port")
			if err := reader.Parse(nil); err != nil {
				return err
			}
			if instancePort != i.Port {
				return fmt.Errorf("instance config %s specifies port %d but was selected for port %d", i.InstancePath, instancePort, i.Port)
			}
		}
	}
	return nil
}

// Parse selects the instance with native flag/config conversion, then loads
// global < service public < port instance < explicit -c < CLI. -c= disables all
// input files. Boolean classification comes from these actual flags.
func (i *ServiceConfig) Parse(flags *lfhflag.FlagSet, args []string) error {
	if err := i.Select(flags, args); err != nil {
		return err
	}
	flags.ConfigFiles(i.GlobalPath, i.PublicPath, i.InstancePath).Name("config")
	return flags.Parse(args)
}
