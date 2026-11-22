package conf_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

func TestGlobalGatewayInterspersedCommandAndJoinArguments(t *testing.T) {
	defaultPath := filepath.Join(t.TempDir(), "missing.toml")
	for _, tc := range []struct {
		name string
		args []string
		want []string
	}{
		{name: "root", args: []string{"-gw", "localhost:9000", "mount", "/mount"}, want: []string{"mount", "/mount"}},
		{name: "command", args: []string{"mount", "--gw", "localhost:9000", "/mount"}, want: []string{"mount", "/mount"}},
		{name: "join", args: []string{"gw", "join", "-gw", "localhost:9000", "http://peer:9001"}, want: []string{"gw", "join", "http://peer:9001"}},
		{name: "before join", args: []string{"gw", "-gw", "localhost:9000", "join", "http://peer:9001"}, want: []string{"gw", "join", "http://peer:9001"}},
		{name: "after target", args: []string{"gw", "join", "http://peer:9001", "--gw=localhost:9000"}, want: []string{"gw", "join", "http://peer:9001"}},
		{name: "last wins", args: []string{"-gw=http://old:8000", "auth", "-gw", "localhost:9000", "-port", "7000"}, want: []string{"auth", "-port", "7000"}},
		{name: "bool before gateway", args: []string{"mount", "--foreground", "-gw", "localhost:9000", "/mount"}, want: []string{"mount", "--foreground", "/mount"}},
		{name: "external auth bool", args: []string{"server", "meta", "--external-auth", "-gw", "localhost:9000"}, want: []string{"server", "meta", "--external-auth"}},
		{name: "raft compaction bool", args: []string{"server", "meta", "--allow-raft-wal-compaction", "-gw", "localhost:9000"}, want: []string{"server", "meta", "--allow-raft-wal-compaction"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, remaining, err := prepareGlobalGatewayAt(tc.args, defaultPath)
			if err != nil {
				t.Fatal(err)
			}
			if opts.Gateway != "http://localhost:9000" || !opts.Explicit || !opts.FromCLI {
				t.Fatalf("unexpected global gateway: %+v", opts)
			}
			if !reflect.DeepEqual(remaining, tc.want) {
				t.Fatalf("remaining=%q want=%q", remaining, tc.want)
			}
		})
	}
}

func TestGlobalGatewayPreservesLiteralArgumentsAndOtherFlagValues(t *testing.T) {
	defaultPath := filepath.Join(t.TempDir(), "missing.toml")
	for _, args := range [][]string{
		{"mount", "--metadata", "-gw", "/mount"},
		{"server", "data", "--directory", "--gw", "--listen", "127.0.0.1:0"},
		{"mount", "--", "-gw", "literal", "-c", "literal.toml"},
		{"gw", "join", "--", "-gw"},
		{"history", "list", "--path", "-gw"},
	} {
		opts, remaining, err := prepareGlobalGatewayAt(args, defaultPath)
		if err != nil {
			t.Fatalf("args=%q err=%v", args, err)
		}
		if opts.Gateway != conf.DefaultGatewayURL || opts.Explicit || opts.FromCLI {
			t.Fatalf("literal argument became gateway: args=%q opts=%+v", args, opts)
		}
		if !reflect.DeepEqual(remaining, args) {
			t.Fatalf("arguments changed: got=%q want=%q", remaining, args)
		}
	}
	args := []string{"-gw", "localhost:9000", "gw", "join", "--", "-gw"}
	opts, remaining, err := prepareGlobalGatewayAt(args, defaultPath)
	if err != nil || opts.Gateway != "http://localhost:9000" || !reflect.DeepEqual(remaining, []string{"gw", "join", "--", "-gw"}) {
		t.Fatalf("global before literal tail: opts=%+v args=%q err=%v", opts, remaining, err)
	}
}

func TestGlobalGatewayConfigAndCommandLinePrecedence(t *testing.T) {
	directory := t.TempDir()
	defaultPath := filepath.Join(directory, "config.toml")
	overridePath := filepath.Join(directory, "override.toml")
	if err := os.WriteFile(defaultPath, []byte("[cluster]\ngw='http://default:7420'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overridePath, []byte("[cluster]\ngw='override:7421'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, gateway string
		args, want    []string
		fromCLI       bool
		config        string
	}{
		{name: "default config", gateway: "http://default:7420", args: []string{"mount", "/mount"}, want: []string{"mount", "/mount"}, config: defaultPath},
		{name: "command config", gateway: "http://override:7421", args: []string{"gw", "join", "-c", overridePath, "http://target:7422"}, want: []string{"gw", "join", "-c", overridePath, "http://target:7422"}, config: overridePath},
		{name: "root config", gateway: "http://override:7421", args: []string{"-c", overridePath, "server", "meta", "--listen", "127.0.0.1:0"}, want: []string{"server", "meta", "-c", overridePath, "--listen", "127.0.0.1:0"}, config: overridePath},
		{name: "CLI", gateway: "http://cli:7422", args: []string{"auth", "-c", overridePath, "--gw", "cli:7422"}, want: []string{"auth", "-c", overridePath}, fromCLI: true, config: overridePath},
		{name: "later config", gateway: "http://default:7420", args: []string{"-c", overridePath, "auth", "-c", defaultPath}, want: []string{"auth", "-c", overridePath, "-c", defaultPath}, config: defaultPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, remaining, err := prepareGlobalGatewayAt(tc.args, defaultPath)
			if err != nil {
				t.Fatal(err)
			}
			if opts.Gateway != tc.gateway || !opts.Explicit || opts.FromCLI != tc.fromCLI || opts.ConfigPath != tc.config {
				t.Fatalf("unexpected precedence: opts=%+v", opts)
			}
			if !reflect.DeepEqual(remaining, tc.want) {
				t.Fatalf("remaining=%q want=%q", remaining, tc.want)
			}
		})
	}
}

func TestGlobalGatewayReadErrorsDoNotBreakOutputPathsOrHelp(t *testing.T) {
	directory := t.TempDir()
	missing := filepath.Join(directory, "missing.toml")
	malformed := filepath.Join(directory, "malformed.toml")
	if err := os.WriteFile(malformed, []byte("[cluster\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		path string
		fail bool
	}{
		{name: "missing default", args: []string{"gw", "join", "http://target:7420"}, path: missing},
		{name: "missing explicit", args: []string{"auth", "-c", missing}, path: malformed, fail: true},
		{name: "malformed input", args: []string{"auth", "-c", malformed}, path: missing, fail: true},
		{name: "setup output", args: []string{"setup", "-c", missing}, path: malformed},
		{name: "root setup output", args: []string{"-c", missing, "setup"}, path: malformed},
		{name: "new output", args: []string{"new", "-c", missing}, path: malformed},
		{name: "mkfs output", args: []string{"mkfs", "-c", missing}, path: malformed},
		{name: "config set creates", args: []string{"config", "set", "-c", missing, "--key", "cluster.gw", "--value", "localhost:7420"}, path: malformed},
		{name: "service disable removed config", args: []string{"service", "disable", "-c", missing}, path: malformed},
		{name: "service disable damaged config", args: []string{"service", "disable", "-c", malformed}, path: malformed},
		{name: "help", args: []string{"auth", "--help"}, path: malformed},
		{name: "help command", args: []string{"help", "auth"}, path: malformed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := prepareGlobalGatewayAt(tc.args, tc.path)
			if (err != nil) != tc.fail {
				t.Fatalf("err=%v wantFailure=%v", err, tc.fail)
			}
		})
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("global configuration read created output/missing file: %v", err)
	}
}

func TestGlobalGatewayRejectsInvalidValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.toml")
	for _, args := range [][]string{
		{"auth", "-gw"},
		{"auth", "--gw="},
		{"auth", "-gw", "--"},
		{"auth", "-gw", "ftp://host:7420"},
		{"auth", "-gw", "http://user:password@host:7420"},
		{"auth", "-gw", "http://host:7420?query=yes"},
	} {
		if _, _, err := prepareGlobalGatewayAt(args, path); err == nil {
			t.Fatalf("invalid gw accepted: %q", args)
		}
	}
}

func globalSchema() (*lfhflag.FlagSet, error) {
	_, flags, err := storage.Flags("compactfs global gateway", false)
	return flags, err
}
func prepareGlobalGatewayAt(args []string, path string) (conf.GatewayOptions, []string, error) {
	schema, err := globalSchema()
	if err != nil {
		return conf.GatewayOptions{}, nil, err
	}
	return conf.PrepareGatewayAt(args, path, schema)
}
