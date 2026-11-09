package cmd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
	"github.com/pelletier/go-toml/v2"
)

type serviceConfigInfo struct {
	Port         int
	PublicPath   string
	InstancePath string
	kind         string
	globalPath   string
	explicitPath string
	disable      bool
}

type layeredServiceFlags interface {
	ConfigFiles(...string) *lfhflag.ConfigFileBuilder
}

func serviceInstancePath(kind string, port int) (string, error) {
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
	global, err := DefaultConfigPath()
	if err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(global), fmt.Sprintf("%s-%d.toml", kind, port)), nil
}

func serviceFlagSet(kind string, defaultPort int, args []string) (*lfhflag.FlagSet, *serviceConfigInfo, error) {
	info, err := loadServiceConfig(kind, defaultPort, args)
	if err != nil {
		return nil, nil, err
	}
	f := lfhflag.NewFlagSet("compactfs "+kind, lfhflag.ContinueOnError)
	f.ConfigFile("").Name("config").Alias("c")
	return f, info, nil
}

// loadServiceConfig resolves the instance selector using normal flag/config
// conversion. The selected instance cannot silently redirect to another port.
func loadServiceConfig(kind string, defaultPort int, args []string) (*serviceConfigInfo, error) {
	global, err := DefaultConfigPath()
	if err != nil {
		return nil, err
	}
	instance, err := serviceInstancePath(kind, defaultPort)
	if err != nil {
		return nil, err
	}
	if kind == "gw" {
		kind = "gateway"
	}
	info := &serviceConfigInfo{Port: defaultPort, kind: kind, globalPath: global, PublicPath: filepath.Join(filepath.Dir(global), kind+".toml"), InstancePath: instance}
	if serviceHelpRequested(args) {
		return info, nil
	}
	selector := lfhflag.NewFlagSet("compactfs service config", lfhflag.ContinueOnError)
	selector.SetOutput(io.Discard)
	selector.ConfigFile("").Name("config").Alias("c")
	selector.IntConfigVar(&info.Port, "port", kind, "port", defaultPort, "instance port")
	filtered := serviceSelectorArgs(args)
	if err := info.parseCompatible(selector, filtered, []string{global, info.PublicPath}); err != nil {
		return nil, err
	}
	explicit := false
	selector.Visit(func(flag *lfhflag.Flag) { explicit = explicit || flag.Name == "config" })
	if explicit {
		info.explicitPath = selector.Lookup("config").Value.String()
		info.disable = info.explicitPath == ""
	}
	info.InstancePath, err = serviceInstancePath(kind, info.Port)
	if err != nil {
		return nil, err
	}
	if !info.disable {
		reader := lfhflag.NewFlagSet("compactfs instance selector", lfhflag.ContinueOnError)
		reader.SetOutput(io.Discard)
		reader.ConfigFile(info.InstancePath)
		var instancePort int
		reader.IntConfigVar(&instancePort, "port", kind, "port", info.Port, "instance port")
		if err := reader.Parse(nil); err != nil {
			return nil, err
		}
		if instancePort != info.Port {
			return nil, fmt.Errorf("instance config %s specifies port %d but was selected for port %d", info.InstancePath, instancePort, info.Port)
		}
	}
	return info, nil
}

// Only select the bootstrap options here; their values are interpreted by the
// flag package. All ordinary options remain for the final service FlagSet.
func serviceSelectorArgs(args []string) []string {
	var selected []string
	booleans, _ := gatewayBooleanFlags()
	booleans["external-auth"] = true
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		name, _, equal := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "port" || name == "c" || name == "config" {
			selected = append(selected, arg)
			if !equal && i+1 < len(args) {
				i++
				selected = append(selected, args[i])
			}
			continue
		}
		if !equal && !booleans[name] && i+1 < len(args) && args[i+1] != "--" {
			i++
		}
	}
	return selected
}

func serviceHelpRequested(args []string) bool {
	booleans, _ := gatewayBooleanFlags()
	booleans["external-auth"] = true
	for at := 0; at < len(args); at++ {
		arg := args[at]
		if arg == "--" {
			return false
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		name, _, equals := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "h" || name == "help" {
			return true
		}
		if !equals && !booleans[name] && at+1 < len(args) {
			at++
		}
	}
	return false
}

func (i *serviceConfigInfo) Parse(flags *lfhflag.FlagSet, args []string) error {
	paths := []string{i.globalPath, i.PublicPath, i.InstancePath}
	if native, ok := any(flags).(layeredServiceFlags); ok {
		native.ConfigFiles(paths...).Name("config")
		return flags.Parse(args)
	}
	return i.parseCompatible(flags, args, paths)
}

// delayConfigValue lets the ordinary parser validate and record -c while the
// compatibility path defers file loading until all layers can be applied.
type delayConfigValue struct {
	lfhflag.Value
	delayed bool
}

func (v *delayConfigValue) String() string {
	if v == nil || v.Value == nil || v.delayed {
		return ""
	}
	return v.Value.String()
}

func (i *serviceConfigInfo) parseCompatible(flags *lfhflag.FlagSet, args, paths []string) error {
	flags.ConfigFile("").Name("config")
	if flags.Lookup("config") == nil {
		flags.String("config", i.InstancePath, "service config override")
	}
	if flags.Lookup("c") == nil {
		flags.Alias("config", "c")
	}
	configFlag := flags.Lookup("config")
	proxy := &delayConfigValue{Value: configFlag.Value, delayed: true}
	configFlag.Value = proxy
	err := flags.Parse(args)
	proxy.delayed = false
	configFlag.Value = proxy.Value
	if err != nil {
		return err
	}
	cli := map[string]bool{}
	flags.Visit(func(flag *lfhflag.Flag) { cli[flag.Name] = true })
	if cli["config"] {
		if configFlag.Value.String() == "" {
			return nil
		}
		paths = append(append([]string(nil), paths...), configFlag.Value.String())
	}
	snapshots := make([]map[string]any, len(paths))
	highest := ""
	for at := len(paths) - 1; at >= 0; at-- {
		path := paths[at]
		if _, err := os.Stat(path); err != nil {
			if errors.Is(err, os.ErrNotExist) && !(cli["config"] && at == len(paths)-1) {
				continue
			}
			return fmt.Errorf("read service config %s: %w", path, err)
		}
		reader := lfhflag.NewFlagSet("service config layer", lfhflag.ContinueOnError)
		reader.SetOutput(io.Discard)
		reader.ConfigFile(path)
		if err := reader.Parse(nil); err != nil {
			return err
		}
		snapshots[at] = reader.GetConfig().AllSettings()
		if highest == "" {
			highest = path
		}
	}
	config := flags.GetConfig()
	merged := map[string]any{}
	for _, values := range snapshots {
		if values != nil {
			mergeServiceSettings(merged, values)
		}
	}
	// Merge once into a fresh Viper map: incremental Viper merges can retain
	// an old table when a later source replaces it with a scalar.
	view := lfhflag.NewFlagSet("service config view", lfhflag.ContinueOnError)
	view.ConfigFile("")
	config.Viper = view.GetConfig().Viper
	if err := config.MergeConfigMap(merged); err != nil {
		return err
	}
	config.SetConfigFile(highest)
	var bindErr error
	flags.VisitAll(func(flag *lfhflag.Flag) {
		key := strings.Trim(strings.Join([]string{flag.ConfigTitle, flag.ConfigKey}, "."), ".")
		if bindErr != nil || cli[flag.Name] || key == "" || !config.IsSet(key) {
			return
		}
		// v1.1.2 appends CSV into StringSlice and cannot read native arrays.
		// Assign the final native array once, preserving comma-bearing URLs.
		if value, ok := flag.Value.(*lfhflag.StringSlice); ok {
			*value = append(lfhflag.StringSlice{}, config.GetStringSlice(key)...)
			return
		}
		bindErr = flags.Set(flag.Name, config.ReadConfigToString(flag.ConfigTitle, flag.ConfigKey))
		if bindErr != nil {
			bindErr = fmt.Errorf("invalid service config key %s: %w", key, bindErr)
		}
	})
	return bindErr
}

// saveGatewayPeers rewrites only this instance's peers while preserving all
// other TOML settings. It never follows an existing config/lock symlink.
func saveGatewayPeers(instancePath string, peers []string) error {
	path, err := filepath.Abs(expandUser(instancePath))
	if err != nil {
		return err
	}
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	for _, candidate := range []string{path, path + ".lock"} {
		if info, err := os.Lstat(candidate); err == nil {
			if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
				return fmt.Errorf("refusing non-regular gateway config or lock %s", candidate)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	var unlock func()
	for {
		unlock, err = lockStorageState(path)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer unlock()
	if info, err := os.Lstat(path); err == nil && (info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular()) {
		return fmt.Errorf("refusing non-regular gateway config %s", path)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	reader := lfhflag.NewFlagSet("compactfs gateway peers", lfhflag.ContinueOnError)
	reader.SetOutput(io.Discard)
	reader.ConfigFile(path)
	if err := reader.Parse(nil); err != nil {
		return err
	}
	settings := reader.GetConfig().AllSettings()
	section, ok := settings["gateway"].(map[string]any)
	if !ok {
		if _, exists := settings["gateway"]; exists {
			return errors.New("gateway config section must be a table")
		}
		section = map[string]any{}
		settings["gateway"] = section
	}
	unique := make(map[string]bool, len(peers))
	clean := make([]string, 0, len(peers))
	for _, peer := range peers {
		peer, err = normalizeGatewayURL(peer)
		if err != nil {
			return err
		}
		if !unique[peer] {
			unique[peer] = true
			clean = append(clean, peer)
		}
	}
	sort.Strings(clean)
	section["peers"] = clean
	body, err := toml.Marshal(settings)
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".gateway-config-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if _, err = temp.Write(body); err == nil {
		err = temp.Sync()
	}
	err = errors.Join(err, temp.Close())
	if err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}

func mergeServiceSettings(dst, source map[string]any) {
	for key, value := range source {
		if table, ok := value.(map[string]any); ok {
			previous, ok := dst[key].(map[string]any)
			if !ok {
				previous = map[string]any{}
			}
			mergeServiceSettings(previous, table)
			dst[key] = previous
		} else {
			dst[key] = value
		}
	}
}
