package cmd

import (
	"fmt"
	"io"
	"strings"

	lfhflag "github.com/lfhy/flag"
)

const DefaultGatewayURL = "http://127.0.0.1:7420"

// GlobalGatewayOptions belongs to one invocation. Explicit distinguishes a
// configured gateway from the local default; local volumes stay local.
type GlobalGatewayOptions struct {
	Gateway    string
	Explicit   bool
	FromCLI    bool
	ConfigPath string
}

// prepareGlobalGateway removes -gw from either side of a command name while
// leaving command flags and positional arguments for their own parser.
func prepareGlobalGateway(args []string) (GlobalGatewayOptions, []string, error) {
	path, err := DefaultConfigPath()
	if err != nil {
		return GlobalGatewayOptions{}, nil, err
	}
	return prepareGlobalGatewayAt(args, path)
}

func prepareGlobalGatewayAt(args []string, defaultPath string) (GlobalGatewayOptions, []string, error) {
	booleans, err := gatewayBooleanFlags()
	if err != nil {
		return GlobalGatewayOptions{}, nil, err
	}
	var parsed, remaining, beforeCommandConfig []string
	commandSeen, help, explicitGateway := false, false, false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			remaining = append(remaining, args[i:]...)
			break
		}
		name, _, equals := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			commandSeen = true
			remaining = append(remaining, arg)
			continue
		}
		if name == "gw" || name == "c" || name == "config" {
			part := []string{arg}
			if !equals {
				if i+1 == len(args) || args[i+1] == "--" {
					return GlobalGatewayOptions{}, nil, fmt.Errorf("-%s 需要参数值", name)
				}
				i++
				part = append(part, args[i])
			}
			parsed = append(parsed, part...)
			if name == "gw" {
				explicitGateway = true
			} else if commandSeen {
				remaining = append(remaining, part...)
			} else {
				beforeCommandConfig = append(beforeCommandConfig, part...)
			}
			continue
		}
		remaining = append(remaining, arg)
		if name == "h" || name == "help" {
			help = true
		}
		// Preserve an option's value even when it looks like a global flag:
		// "--metadata -gw" names a metadata path. Unknown options are left
		// for the command parser, conservatively consuming one value.
		if !equals && !booleans[name] && i+1 < len(args) && args[i+1] != "--" {
			i++
			remaining = append(remaining, args[i])
		}
	}
	remaining = insertGlobalConfig(remaining, beforeCommandConfig)
	opts := GlobalGatewayOptions{ConfigPath: defaultPath}
	flags := lfhflag.NewFlagSet("compactfs global", lfhflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.ConfigFile(defaultPath).Name("config").Alias("c")
	flags.StringConfigVar(&opts.Gateway, "gw", "cluster", "gw", DefaultGatewayURL, "连接的网关地址")
	// Preserve output paths, offline service removal and help semantics.
	skipConfig := help || globalConfigIsOutput(remaining)
	if skipConfig {
		flags = lfhflag.NewFlagSet("compactfs global", lfhflag.ContinueOnError)
		flags.SetOutput(io.Discard)
		flags.StringVar(&opts.Gateway, "gw", DefaultGatewayURL, "连接的网关地址")
		flags.StringVar(&opts.ConfigPath, "config", defaultPath, "配置文件路径")
		flags.Alias("config", "c")
		flags.SetConfigFlagName("global-input")
	}
	if err := flags.Parse(parsed); err != nil {
		return GlobalGatewayOptions{}, nil, err
	}
	if !skipConfig {
		opts.ConfigPath = flags.Lookup("config").Value.String()
		if !explicitGateway && flags.GetConfig().IsSet("cluster.gw") {
			if _, ok := flags.GetConfig().Get("cluster.gw").(string); !ok {
				return GlobalGatewayOptions{}, nil, fmt.Errorf("cluster.gw 必须是字符串")
			}
		}
		opts.Explicit = explicitGateway || flags.GetConfig().IsSet("cluster.gw")
	} else {
		opts.Explicit = explicitGateway
	}
	opts.FromCLI = explicitGateway
	opts.Gateway, err = normalizeGatewayURL(opts.Gateway)
	if err != nil {
		return GlobalGatewayOptions{}, nil, err
	}
	return opts, remaining, nil
}

func normalizeGatewayURL(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("gw 地址不能为空")
	}
	if !strings.Contains(value, "://") {
		value = "http://" + value
	}
	return clusterBaseURL(value, false)
}

// Root -c moves after command/subcommand names and before their first option;
// subsequent command-specific -c arguments retain their original precedence.
func insertGlobalConfig(args, prefix []string) []string {
	if len(prefix) == 0 {
		return args
	}
	at := len(args)
	for i := 1; i < len(args); i++ {
		if strings.HasPrefix(args[i], "-") && args[i] != "-" {
			at = i
			break
		}
	}
	out := make([]string, 0, len(args)+len(prefix))
	out = append(out, args[:at]...)
	out = append(out, prefix...)
	return append(out, args[at:]...)
}

func globalConfigIsOutput(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "setup", "new", "mkfs", "help":
		return true
	case "service":
		return len(args) > 1 && args[1] == "disable"
	case "config", "cfg":
		return len(args) > 1 && args[1] == "set"
	}
	return false
}

func gatewayBooleanFlags() (map[string]bool, error) {
	// Inspect shared definitions without calling a command Init, parsing a
	// configuration file, or opening storage.
	_, flags, err := storageFlags("compactfs global gateway", false)
	if err != nil {
		return nil, err
	}
	booleans := make(map[string]bool)
	flags.VisitAll(func(flag *lfhflag.Flag) {
		if value, ok := flag.Value.(interface{ IsBoolFlag() bool }); ok && value.IsBoolFlag() {
			booleans[flag.Name] = true
			for _, alias := range flag.Aliases {
				booleans[alias] = true
			}
		}
	})
	// Flags owned by individual non-storage command parsers.
	for _, name := range strings.Fields("h help all block json detail watch follow errors read-only foreground auto-mount recursive dry-run replace parents yes config-only daemon external-auth remote-compression compute-force-remote wait reader disabled multi-user draining maintenance-gc") {
		booleans[name] = true
	}
	return booleans, nil
}
